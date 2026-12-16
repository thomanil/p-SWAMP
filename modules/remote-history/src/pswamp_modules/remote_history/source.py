# SPDX-License-Identifier: Apache-2.0
# Copyright Contributors to the p-SWAMP Project.

"""``RemoteHistory``: a history source over a remote data service.

The deployment runs a small REST service in front of whatever store holds its
history; this source speaks the contract (doc/remote-data-integration-contract.md)
and knows nothing of the store::

    REMOTE_URL=http://remote-data-stub:8100
    REMOTE_TIMEOUT=30
    REMOTE_COVERAGE_TIMEOUT=10
    REMOTE_PAGE=30000

- ``acoverage`` is ``GET /v1/coverage``.
- ``aread`` is ``POST /v1/queries``, targeting ``PAGE`` station records and
  finishing the final timestamp: records arrive as streamed NDJSON, read a
  line at a time as the player pulls them. A full page is followed by the next,
  from the instant after its last record, so a range of months is many small
  queries and a gap of weeks costs none. The connection paces the service, and
  closing the stream early (a seek) closes the connection, which is the
  service's cue to stop.
- ``TIMEOUT`` bounds the wait for a response to start and for the lines of each
  stream chunk;
  a paused replay reads nothing and is not timed out.
- ``COVERAGE_TIMEOUT`` bounds the coverage call, which a seek and a switch
  to this source wait on.

Written as async code, because the data is: a script calls the synchronous
``read`` and ``coverage``, which drive these on a private event loop. A client
is made per call (one ``aread``, all its pages) and closed at its end (an
``httpx`` connection pool belongs to the loop it was made in, and each of those
calls may run in its own), unless ``http_client`` supplies one, as the tests do.
"""

from __future__ import annotations

import asyncio
import cmath
import collections
import contextlib
import functools
import itertools
import math
from collections.abc import AsyncIterator, AsyncGenerator
from datetime import datetime, timedelta, timezone
from typing import Any
from uuid import uuid4

import httpx
import msgspec

from pswamp_core.time_range import TimeRange
from pswamp_core.playable import Playable
from pswamp_core.settings import EnvSetting
from pswamp_core.sources import SourceModule
from pswamp_core.util.msgspec_models import struct_type
from pswamp_core.util.time import ensure_utc
from pswamp_models.pmu import PmuFrame, PmuHeader
from pswamp_models.remote_data import Phasor, RecordMessage, RemoteDataQuery
from pswamp_models.remote_data.messages import EndResponse, ErrorResponse, RecordResponse

__all__ = ["RemoteHistory"]

_MICROSECOND = timedelta(microseconds=1)

#: How many timestamps from the start of the history are read to find its data rate.
_RATE_PROBE = 5
#: The rate of a history with fewer than two timestamps, which has none: the contract's 20 ms interval.
_CONTRACT_RATE = 50.0


# msgspec parses the lines instead of pydantic for more performance.
# Its structs are derived from the contract's models, so they cannot drift from them.
# The lines' envelope (mRID, v, ts, seq) is not used, so msgspec skips it.
_ENVELOPE = ("mrid", "v", "ts", "seq")
_Phasor     = struct_type(Phasor)
_Record     = struct_type(RecordMessage)
_RecordLine = struct_type(RecordResponse, exclude=_ENVELOPE, tag_field="kind")
_EndLine    = struct_type(EndResponse   , exclude=_ENVELOPE, tag_field="kind")
_ErrorLine  = struct_type(ErrorResponse , exclude=_ENVELOPE, tag_field="kind")

_LINE = msgspec.json.Decoder(_RecordLine | _EndLine | _ErrorLine)


# The summaries below take either, by attribute: what is read off the wire, and the models.
PhasorLike = Phasor | _Phasor
RecordLike = RecordMessage | _Record


#: What each station contributes to a frame: (measurement, unit).
_STATION_COLUMNS = (
    ("f"    , "Hz"  ),
    ("df"   , "Hz/s"),
    ("P"    , "MW"  ),
    ("Q"    , "Mvar"),
    ("v_dev", "%"   ),
    ("VUF"  , "%"   ),
)

#: Where each phase's angle sits relative to L1 in the service's data: L2 lags L1 by 120
#: degrees, L3 leads it by 120 (the usual positive sequence).
_PHASE_OFFSET_DEG = {"L1": 0.0, "L2": -120.0, "L3": 120.0}


#: Each phase's rotation in the positive sequence as a unit phasor, ``rect(1, offset)``: made once.
_SHIFT = {phase: cmath.rect(1.0, math.radians(offset)) for phase, offset in _PHASE_OFFSET_DEG.items()}
_ROOT3 = math.sqrt(3)


@functools.lru_cache(maxsize=1 << 16)
def _feeder_name(name: str, phase: str) -> str:
    """A current phasor's name less its phase: the feeder it belongs to. The names repeat every frame."""
    return name.removesuffix(f"_{phase}")


def _summary(phasors: list[PhasorLike]) -> tuple[float | None, float | None, float | None, float | None]:
    """What a station's frame columns say of its phasors, in one pass over them: ``(P, Q,
    v_dev, VUF)``. A phasor without a magnitude, or with one of zero, is missing.

    - **P, Q**: active (W) and reactive (var) power through the station: the larger of what its
      feeders bring in and what they take out (``_through``); ``None`` without a feeder. A feeder
      is the current phasors of one station, level and bank whose names differ only by phase.
      Each current is paired with the voltage phasor of the same station, level and phase (the
      first, if several) to give that phase's complex power ``S = V * conj(I)``, so
      ``P = V I cos(a)`` and ``Q = V I sin(a)`` with ``a`` the voltage angle minus the current
      angle. A feeder's power is the sum over its phases; a current with no voltage is skipped.
    - **v_dev**: percent by which a voltage magnitude (V, phase to neutral) misses the nominal
      ``kv / sqrt(3)`` of its level; the one furthest off, with its sign.
    - **VUF**: percent, negative-sequence over positive-sequence voltage, the worst of the
      levels (the voltage phasors by station, level and bank). A level missing a phase, or a
      phase without an angle, has none. The service's phase rotation is the positive one.

    One pass, not one per column: this runs for every station of every frame, on the event
    loop, and was most of what a frame cost the server."""
    deviation: float | None = None
    furthest = -1.0  # abs(deviation)
    levels: dict[tuple, dict[str, PhasorLike]] = {}
    voltage_of: dict[tuple, PhasorLike] = {}
    currents: list[PhasorLike] = []
    for phasor in phasors:
        magnitude = phasor.magnitude
        if magnitude is None or not magnitude > 0:
            continue
        if phasor.kind == "U":
            kv = phasor.kv
            if kv > 0:
                off = (magnitude / (kv * 1000 / _ROOT3) - 1) * 100
                if abs(off) > furthest:
                    deviation, furthest = off, abs(off)
            levels.setdefault((phasor.station, kv, phasor.bank), {})[phasor.phase] = phasor
            if phasor.angle is not None:
                voltage_of.setdefault((phasor.station, kv, phasor.phase), phasor)
        elif phasor.kind == "I" and phasor.angle is not None:
            currents.append(phasor)

    power_of: dict[tuple, complex] = {}  # feeder -> complex power in VA
    for current in currents:
        voltage = voltage_of.get((current.station, current.kv, current.phase))
        if voltage is None:
            continue
        feeder = (current.station, current.kv, current.bank, _feeder_name(current.name, current.phase))
        phase_power = cmath.rect(voltage.magnitude * current.magnitude, math.radians(voltage.angle - current.angle))
        power_of[feeder] = power_of.get(feeder, 0j) + phase_power
    if power_of:
        active = _through([power.real for power in power_of.values()])
        reactive = _through([power.imag for power in power_of.values()])
    else:
        active = reactive = None

    unbalance: float | None = None
    for level in levels.values():
        if level.keys() != _SHIFT.keys():
            continue
        positive = negative = 0j
        for phase, phasor in level.items():
            if phasor.angle is None:
                break
            voltage = cmath.rect(phasor.magnitude, math.radians(phasor.angle))
            shift = _SHIFT[phase]
            positive += voltage / shift
            negative += voltage * shift
        else:
            positive, negative = positive / 3, negative / 3
            if abs(positive) > 0:
                ratio = abs(negative) / abs(positive) * 100
                if unbalance is None or ratio > unbalance:
                    unbalance = ratio
    return active, reactive, deviation, unbalance


def _through(flows: list[float]) -> float:
    """What passes a station: the larger of what its feeders bring in and what they take
    out. Which direction is positive does not matter."""
    return max(sum(f for f in flows if f > 0), -sum(f for f in flows if f < 0))




class RemoteHistory(Playable, SourceModule):
    """A history from a remote data service. ``http_client`` (an
    ``httpx.AsyncClient``) replaces the connection, for tests."""

    name = "remote-history"
    kind = "history"
    outputs = (PmuFrame,)
    env_settings = (
        EnvSetting("URL", "Base URL of the remote data service, e.g. http://remote-data:8100", required=True),
        EnvSetting("TIMEOUT", "Seconds to wait for an answer to start, and for the lines of each timestamp", default="30", kind="seconds"),
        EnvSetting("COVERAGE_TIMEOUT", "Seconds to wait for the coverage, which a seek waits on", default="10", kind="seconds"),
        EnvSetting("PAGE", "Records per query; a full page is followed by the next", default="30000", kind="int"),
    )

    def __init__(
        self,
        source: str | None = None,
        *,
        http_client: Any | None = None,
        **settings: Any,
    ) -> None:
        super().__init__(source, **settings)
        self.url: str = self.settings.url.rstrip("/")
        self.timeout: float = self.settings.timeout.total_seconds()
        self.coverage_timeout: float = self.settings.coverage_timeout.total_seconds()
        self.page: int = self.settings.page
        if not isinstance(self.page, int) or self.page < 1:
            raise ValueError(f"{type(self).__name__}: PAGE must be a positive number of records, not {self.page!r}")
        self.rate: float | None = None  # frames/s: measured once, by the first read, then kept
        #: The last frame's stations and rate, and its header, which a frame of the same stations reuses.
        self._layout: tuple | None = None
        self._header: PmuHeader | None = None
        self._http_client = http_client


    @contextlib.asynccontextmanager
    async def _http(self) -> AsyncGenerator[Any, None]:
        if self._http_client is not None:
            yield self._http_client
            return
        async with httpx.AsyncClient(base_url=self.url, timeout=10.0) as http:
            yield http


    async def acoverage(self) -> TimeRange | None:
        try:
            async with self._http() as http:
                response = await http.get(
                    "/v1/coverage", timeout=self.coverage_timeout
                )
        except Exception as error:  # the message a person sees when the service is down
            raise ConnectionError(f"cannot reach {self.url or 'the service'}: {type(error).__name__}: {error}") from error
        response.raise_for_status()
        body = response.json()

        if body.get("start") is None:
            return None
        return TimeRange(
            _instant(body["start"]),
            None if body.get("end") is None else _instant(body["end"])
        )


    async def aread(
        self,
        start: datetime | None = None,
        end: datetime | None = None,
        stations: list[str] | None = None,
    ) -> AsyncIterator[PmuFrame]:
        rate = await self._measure_rate()
        window = TimeRange(start, end)
        request_id = uuid4().hex
        page_start = window.start
        async with self._http() as http:
            for page in itertools.count(1):
                page_id = f"{request_id}.{page}"
                query = RemoteDataQuery(
                    start=page_start,
                    end=window.end,
                    stations=stations,
                    limit=self.page,
                )
                received = 0
                last: datetime | None = None
                wanted = TimeRange(page_start, window.end)  # a service may send more; it is dropped
                # aclosing: a stream closed early (a seek) closes this page's connection at once.
                async with contextlib.aclosing(self._groups(http, page_id, query)) as groups:
                    async for records in groups:
                        received += len(records)
                        timestamp = records[0].ts
                        if last is not None and timestamp < last:
                            raise RuntimeError(f"{self.source}: records are not in timestamp order")
                        last = timestamp
                        if wanted.contains(timestamp):
                            yield self._frame(records, rate)
                if received < self.page or last is None:
                    return  # the service has no more
                following = last + _MICROSECOND
                if page_start is not None and following <= page_start:
                    raise RuntimeError(f"{self.source}: page {page_id} did not move past {page_start.isoformat()}")
                if window.end is not None and following >= window.end:
                    return
                page_start = following


    async def _measure_rate(self) -> float:
        """The history's data rate, read once off its first timestamps and kept: every frame of
        every read carries it, so it cannot change under a seek. One small query from the start
        of the history, closed after ``_RATE_PROBE`` timestamps; the rate is the closest spacing
        of them, so an outage among them does not slow it. A history with fewer than two
        timestamps has no spacing: the contract's rate, and the next read tries again."""
        if self.rate is None:
            groups: list[list[_Record]] = []
            async with self._http() as http:
                query = RemoteDataQuery(limit=self.page)
                async with contextlib.aclosing(self._groups(http, f"{uuid4().hex}.rate", query)) as stream:
                    async for records in stream:
                        groups.append(records)
                        if len(groups) >= _RATE_PROBE:
                            break
            self.rate = _data_rate(groups)
        return self.rate or _CONTRACT_RATE


    async def _groups(
        self,
        http: Any,
        request_id: str,
        query: RemoteDataQuery,
    ) -> AsyncIterator[list[_Record]]:
        """One page as the records of each timestamp, finishing the last timestamp even if it
        exceeds the limit. The lines are decoded by msgspec into the fields the source uses, with
        no model per record: the service is trusted for what the fields mean, and a line that does
        not fit what is read of it fails the stream.

        ``TIMEOUT`` bounds the lines of one timestamp (a frame), not each line: arming it per
        line was a noticeable part of the cost of reading. It never spans a ``yield``, which a
        paused replay may hold for as long as it likes."""
        request = http.build_request(
            "POST", "/v1/queries", json=query.model_dump(mode="json"),
            headers={"x-request-id": request_id}, timeout=httpx.Timeout(self.timeout, read=None)
        )
        try:
            async with asyncio.timeout(self.timeout):
                response = await http.send(request, stream=True)
        except Exception as error:
            raise ConnectionError(
                f"{self.source}: request {request_id} to {self.url} failed: {type(error).__name__}: {error}"
            ) from error
        try:
            if response.status_code != 200:
                await response.aread()
                raise RuntimeError(f"{self.source}: query refused: HTTP {response.status_code} {response.text[:200]}")
            chunks = response.aiter_bytes()
            ready: collections.deque[Any] = collections.deque()  # decoded lines, not yet read
            pending = b""  # the start of a line whose end has not arrived
            exhausted = False
            sent = 0
            carried: _Record | None = None  # the first record of the next timestamp
            finished = False
            while not finished:
                group: list[_Record] = [] if carried is None else [carried]
                sent += len(group)
                carried = None
                async with asyncio.timeout(self.timeout):
                    while True:
                        # The complete lines of each chunk as it arrives (one chunk may hold
                        # several lines, or end in the middle of one) go to msgspec as bytes, in
                        # one call: cheaper than httpx's text decoding and line splitting, and
                        # than a call per line.
                        while not ready:
                            if exhausted:
                                raise RuntimeError(f"{self.source}: the answer to request {request_id} stopped without an end line")
                            try:
                                chunk = await anext(chunks)
                            except StopAsyncIteration:
                                exhausted = True
                                ready.extend(self._decode_lines(pending, request_id))  # a last line with no newline
                                pending = b""
                                continue
                            complete, newline, pending = (pending + chunk).rpartition(b"\n")
                            if newline:
                                ready.extend(self._decode_lines(complete, request_id))
                        record = self._read(ready.popleft(), request_id)
                        if record is None:  # the end line
                            finished = True
                            break
                        if group and record.ts != group[0].ts:
                            if query.limit is not None and sent >= query.limit:
                                finished = True  # the service ignored the limit
                            else:
                                carried = record
                            break
                        group.append(record)
                        sent += 1
                if group:
                    yield group
        finally:
            await response.aclose()  # closing early closes the connection: the service stops


    def _parse(self, line: bytes, request_id: str) -> _Record | None:
        """A record line as a ``_Record``; ``None`` for the end line; an error line fails the stream."""
        try:
            result = _LINE.decode(line)
        except msgspec.DecodeError as error:
            raise self._undescribed(line, error, request_id) from error
        return self._read(result, request_id)


    def _decode_lines(self, lines: bytes, request_id: str) -> list[Any]:
        """Every line of ``lines`` decoded, blank ones skipped, for ``_read`` in order. A line the
        contract does not describe is kept where it stands as the error it raises, so what comes
        before it is still read, as it would be one line at a time."""
        try:
            return _LINE.decode_lines(lines)
        except msgspec.DecodeError:
            pass
        decoded: list[Any] = []
        for line in lines.split(b"\n"):
            if line.strip():
                try:
                    decoded.append(_LINE.decode(line))
                except msgspec.DecodeError as error:
                    decoded.append(self._undescribed(line, error, request_id))
                    break  # the stream fails there
        return decoded


    def _undescribed(self, line: bytes, error: Exception, request_id: str) -> RuntimeError:
        return RuntimeError(
            f"{self.source}: request {request_id}: a line the contract does not describe "
            f"({error}): {line[:200].decode('utf-8', 'replace')}"
        )


    def _read(self, result: Any, request_id: str) -> _Record | None:
        """A decoded line as a ``_Record``; ``None`` for the end line; an error line, or a line
        that did not decode (``_decode_lines``), fails the stream."""
        if isinstance(result, _RecordLine):
            record = result.msg
            if record.ts.tzinfo is not timezone.utc:
                record.ts = ensure_utc(record.ts)
            return record
        if isinstance(result, _ErrorLine):
            raise RuntimeError(f"{self.source}: request {request_id} failed at the service: {result.msg.message}")
        if isinstance(result, Exception):
            raise result
        return None


    def _frame(self, records: list[RecordLike], rate: float) -> PmuFrame:
        measurements = [m for m, _ in _STATION_COLUMNS]
        units = [u for _, u in _STATION_COLUMNS]
        station: list[str] = []
        values: list[float | None] = []
        seen: set[str] = set()
        for record in records:
            if record.id in seen:
                raise RuntimeError(f"{self.source}: duplicate station {record.id!r} at {record.ts}")
            seen.add(record.id)
            active, reactive, deviation, unbalance = _summary(record.phasors)
            station.extend([record.id] * len(_STATION_COLUMNS))
            values.extend([
                record.frequency,  # Hz
                record.rocof,      # Hz/s
                None if active   is None else active   / 1e6,  # MW
                None if reactive is None else reactive / 1e6,  # Mvar
                deviation,  # %
                unbalance,  # %
            ])
        # Frames of the same stations share one header: validated once, and its header_id
        # (a hash over every column's labels) computed once, here and wherever it is read.
        layout = (rate, *(record.id for record in records))
        header = self._header if layout == self._layout else None
        if header is None:
            header = PmuHeader(
                station=station,
                channel=measurements * len(records),
                measurement=measurements * len(records),
                units=units * len(records),
                data_rate=rate,
            )
            self._layout, self._header = layout, header
        return PmuFrame(timestamp=ensure_utc(records[0].ts), mRID=self.source, header=header, values=values)


def _data_rate(groups: list[list[_Record]]) -> float | None:
    """Frames per second, from the closest pair of consecutive timestamps; ``None`` with fewer
    than two. Three significant figures, so a little jitter in the service's clock still reads
    as 50 Hz."""
    spacings = [
        (later[0].ts - earlier[0].ts).total_seconds()
        for earlier, later in itertools.pairwise(groups)
        if later[0].ts > earlier[0].ts
    ]
    return float(f"{1 / min(spacings):.3g}") if spacings else None


def _instant(value: str) -> datetime:
    return ensure_utc(datetime.fromisoformat(value.replace("Z", "+00:00")))
