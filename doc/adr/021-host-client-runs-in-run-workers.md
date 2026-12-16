# ADR-021: Read each client's run in a run worker, and relay it to the server's pages

- Status: Proposed
- Date: 2026-12-16

## Context

ADR-005 and ADR-006 put a run's sources in the server, which builds every run: hosted on
the transport like a module, a source would put every frame on a second hop, give the
pacing a second clock, and turn a seek into a round trip. ADR-009 gives each client a run
of its own on a recording, and the live sources one shared run each.

The load test (`uv run pswamp test load`) puts the limit of that design in one place: the
server's one event loop. With the remote history playing, a client costs the loop about
1.2 ms per frame, of which the run itself (reading and decoding the history, building and
enriching each frame, pacing) is most; the push to the socket is about a seventh. After
the fixes of December 2026 the server holds 11 clients on a laptop (Apple M4 Pro) and 2 on
GitHub's runner; Kafka, the module workers and the remote data service have room at that
point. A second server replica is no answer: every live run, the grid simulation and the
alarm list are the server's, and the Service would split clients across two of them.

## Decision

We will read each client's run in a **run worker**, a process of its own, and have the
server **relay** it: the server keeps the sockets and the commands, and nothing else of
the run.

- **The run is the same code.** A run worker (`python -m pswamp_core.worker` with
  `PSWAMP_WORKER_RUNS=<app>.toml`) runs a `PipelineRun` with `hosted=True` for each run
  the server opens on it: its sources, its router and its pacing, one clock, as in the
  server. It puts every frame and every `PlayerStatus` on the transport under the
  client's key.
- **The server relays it.** A `RemoteRun` is what the server's web API reads for that
  client, as it read a `PipelineRun` (`BaseRun`): the frames, the status and the modules'
  results off the transport. Its status is the run's last `PlayerStatus`, with the cursor
  at the newest frame. It follows a live source's shared run itself.
- **Four messages** in `pswamp_models.common`, under the run's key: `RunOpen` (the first,
  naming the host, then a lease every 2 s), `RunClose`, `RunGone` (the host does not hold
  that run), and `RunHostAlive` (each host's load, every 2 s, under its own name). A run
  whose lease lapses for 10 s is stopped by its host; a host not heard from for 10 s, or
  one that says `RunGone`, leaves its relays failed, and the next viewer of that key gets
  a new run.
- **The server still makes every run id**, in `RunOpen`'s key, so a key's run ids still
  increase across processes, which the module hosts rely on (`pswamp_core.keys`).
- **A refused player command is still a synchronous 409.** The relay checks it against
  the mirrored status with the router's own checks, in the router's words
  (`player_refusal`, `playback_refusal`); the run's router checks it again on arrival, as
  it always has.
- **Configuration, not code.** `<APP>_RUNS=workers` on the server (default `server`, the
  old way). Compose and k8s read the streamer's runs in two run workers. With the
  in-memory transport the server runs a run host itself, so the tests run the whole
  protocol in one process. The live runs stay in the server.

This amends ADR-005's and ADR-006's "in the server, which builds every run": a run is
read in the process that runs it, which the server picks. It does not move a source onto
the transport as a module: the source stays with its router and its pacing.

## Consequences

- The server's cost per playing client falls to decoding each frame off the transport
  and the push. Measured: see "Measured" below.
- Run workers scale by their replicas, unlike module workers: each run is addressed to
  one host by name, so a second replica takes other runs, never the same frames twice.
- The frame on screen takes one broker hop more (a few milliseconds in compose), and a
  module's result can reach the relay before or after its frame, so the streamer holds a
  result for up to two frame intervals for the next frame (`result_hold`), where one
  sufficed.
- Anything that holds up the server's event loop for tens of milliseconds, a thread
  holding the interpreter included, shows on every streamer page at once as a stall: the
  frames of every relayed run wait behind it, and are sent in a burst after.
- The server decodes every frame of every relayed run (Kafka delivers a topic to the
  process, and the transport decodes each record once); the broker carries each frame to
  one more consumer. The broker is the likely next limit.
- A run worker that stops takes its runs' places in their recordings with it, as a server
  restart does; the page says so, and a reload starts the run on another worker.
- A seek is now a round trip through the broker, as a command already was in compose (the
  router takes its commands off the transport); the 409 is not.

## Measured

`uv run pswamp test load` on a laptop (Apple M4 Pro, Docker Desktop), one level per fresh
compose stack, 60 s of steady load on the remote history:

| The streamer's runs read in | Most clients that pass | What fails first, one level up |
|---|--:|---|
| the server | 11 | 12: modules keep up (76.6 % of messages with fresh stats) |
| two run workers | 16, and 20 once in two | 20–24: stalls (1.0–1.15 % of frame gaps) |
| two run workers, the scan written as text | 24 (twice) | 28: stalls (1.14 %); the run workers at 183 % together |
| three run workers, the scan written as text | 36 (twice) | 40: 46.2 frames/s, stalls (1.49 %); each run worker at 91 %, the server at 108 % |

With two run workers, at 24 clients, every other check had room: 49.0 frames/s, 97 % fresh
stats, `/healthz` p99 30–38 ms; the server was at 95 % of a core (the simulation's engine, in its
container, about 12 of it), the run workers at 160 % together, Kafka at 50 %. The stalls came
every 2.0 s, in every client at once: the SCADA scan, written by the server every 2 s, held the
interpreter for about 60 ms, and frames that come from a run worker wait for the event loop it
holds up. Written as text (`Writer.write_scan`) it takes a tenth of that, and the stalls went
with it; in the server alone it changes nothing (12 clients still fail as before).

So a run worker reads about 13 runs, and the server relays about 36, before the next limit: run
workers scale by replicas; the server is again at about a core, now spent on the push (deflate,
serialising) and on decoding frames off Kafka.

## Alternatives considered

- **Sources as transport-hosted modules** (ADR-005's alternative): still rejected; a run
  worker hosts the whole run, router and pacing with its source.
- **Server replicas**: needs every live run, the simulation and the alarm list moved out
  of the server first, and a store shared between replicas.
- **A thread or a process pool inside the server**: the run's Python work (decoding,
  building frames) holds the interpreter lock, and a pool of processes owned by the
  server is a run worker without its own deployment, scaling or restart.
- **A header-once wire format** to make frames cheaper: rejected for now, the JSON on the
  topics stays as it is.
