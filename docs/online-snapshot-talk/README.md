# Present the online initial snapshot

The Reveal.js deck explains [DBLog Algorithm 1](https://arxiv.org/pdf/2010.12597) before it shows the Go implementation. Allow approximately 30 minutes for the main slides. Use the reference slides for questions about SQL, configuration, and source files.

## Start the presentation

Install Node.js with npm and Python 3. From the repository root, run:

```sh
cd docs/online-snapshot-talk
npm ci
npm start
```

Open [the presentation](http://127.0.0.1:8000/docs/online-snapshot-talk/). After you install Reveal.js, the deck and presenter view can run without Internet access. The external paper link still needs Internet access.

- Use the arrow keys to advance. On the example slides, advance once for each step.
- Press **S** to open the presenter view. It shows the notes and the next slide.
- Press **Esc** for an overview or **F** for full screen.
- To make a PDF in Chrome, open the [print view](http://127.0.0.1:8000/docs/online-snapshot-talk/?print-pdf) and print to PDF with background graphics enabled.

Click a Go reference below a slide or in the source map. The link opens a new tab with the source from your local checkout and highlights the referenced definition. Keep the local server running for these links. The talk does not require a PostgreSQL connection.

## Rehearse the code walkthrough

1. On the example slide, ask which SQL rows the listener must not receive.
2. On the read-order example, move `UPDATE 42` to before LOW. Compare when DBLog and Go run `SELECT`. Ask why both can send the update and the SQL copy.
3. On the visibility example, ask what happens if `SELECT` still sees the old value. Show where `onlineProcessor.commit` calls `visibilityGuard.wait` before the page query.
4. Show `OpenOnline`, `BeginChunk`, `ReadChunk`, and `Complete` in `pq/snapshot/online_v1.go`. Then show `onlineWindow.evict` in `pq/replication/online_snapshot.go`.
5. On the slot diagrams, compare handoff and completed restart. Handoff keeps the connection. Restart opens a new connection to the same slot.
6. In `integration_test/online_snapshot_v1_test.go`, show the test that holds HIGH, changes key `1`, and checks that no snapshot copy of that key reaches the listener.

The slides use short sentences, direct instructions, and consistent names for technical terms. Standard PostgreSQL names, SQL, and Go identifiers stay as written in the source.
