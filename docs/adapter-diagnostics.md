# Adapter failure diagnostics

Scheduled and incremental adapters share finite pipe capture. Stderr is limited
to 128 KiB and stdout to 16 MiB per invocation; the request deadline also covers
stdin backpressure and descendant-held pipes. On overflow the invocation fails
UNKNOWN with a fixed, value-free error. No partial JSON is accepted and no
partial stderr is logged: a credential might cross any truncation boundary.
The invocation's process group is terminated on completion, timeout or overflow.
No reader thread or temporary output file remains.

Within the capture ceiling, scrub the **complete** stderr before retaining the
256-byte head and configured tail. Kelly's quoted-value scrubber is retained: credential values include spaces,
newlines and escaped quotes; an unterminated value is suppressed through the end.
A key-boundary and assignment lookahead guard prevents restarting its greedy key
match within a plain word, without replacing the quoted-value branches.
The default tail is 4 KiB. `CHASKI_ADAPTER_STDERR_TAIL_BYTES` clamps it to 0–64 KiB.
An explicit byte-elision marker separates retained head and tail; UTF-8 cuts do
not emit broken characters. Known credential patterns are scrubbed; arbitrary
unlabelled secrets cannot be identified from plain text alone. Diagnostic values
never enter metric labels.

A scheduled adapter that exits 0 with a partial inventory counts as UNKNOWN, so
its stderr is logged once per run with the same bounds and redaction. An adapter
must not write item content there. Stderr of a complete run is not logged, and
neither is that of a successful incremental run.

These bounds change source behavior only. Installing a new Chaski pin and
releasing an operator hold require their normal independent authorization.
