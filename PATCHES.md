# Boundless patches

Base: lettre v0.11.26, 135e8ed16cf65795db8db053ffa5497192c05178.

Boundless drives SMTP itself over a transport it supplies: it owns the socket,
TLS, SASL, deadlines and every command, and uses lettre's codec, reply parser
and connection for the wire. High-level clients use upstream's negotiation and response-reading paths. Fork tests run with
`cargo test --no-default-features --features smtp-transport,tokio1 --lib --tests`
(the feature set Boundless uses; upstream doctests need a TLS backend). Boundless
tests live under its `protocols::smtp` module.

## Kept patches

### Supplied transport and its handoff

`AsyncSmtpConnection::from_transport` adopts a caller's Tokio stream without
greeting, EHLO, authentication, TLS, retry or QUIT, and `into_transport` returns
it after STARTTLS, refusing while buffered plaintext remains. The connection
reads through a one-byte buffer, so it never reads ahead across that handoff.
Upstream rejects buffered plaintext and closes before TLS in `starttls`.
Boundless drives STARTTLS separately and retires a transport the handoff refuses.
Fork test: `rejected_reply_is_data_and_handoff_preserves_next_bytes`. Boundless:
`independent_tls_mtls_and_starttls_verify_identity_trust_hostname_and_data`,
`required_starttls_is_not_downgraded_when_the_extension_is_missing`.

### Bounded reply reading

`read_response_fact` returns the parsed reply at every SMTP status. Boundless
uses the status and lines in `src/protocols/smtp/wire.rs` for its result and
record. Its reader uses the upstream v0.11.26 total alone for ordinary lines, including long Microsoft 365 replies (lettre/lettre#1168). It retains the CRLF requirement and
100,000-byte total limit. A framing or parse failure returns the bytes already
read in a zeroized `UnparsedResponse` with a static diagnostic. The lookahead
byte can be the final LF. A 100,001-byte line then fails the length check with
a complete capture, while a longer line leaves a prefix of the same length.
`reply_lookahead_can_capture_the_final_lf` checks both and a valid 100,000-byte
line. I/O errors
still return a network error. The incremental parser holds copied continuation
text while the reply is incomplete. It clears those copies on failure or
cancellation, including partial AUTH replies. `Response::into_parts` moves
completed reply lines to Boundless, which clears them on release.

Upstream `read_response` keeps its cumulative read cap, tolerates a bare LF
within a line and turns negative replies into errors. The supplied path shares
upstream's incremental `ResponseParser` and its textless final-line support.
It keeps its framing and error handling for Boundless's reply and record
contract. Fork tests:
`malformed_and_oversized_replies_fail_without_echoing_input`,
`final_reply_may_omit_text`, `an_unread_reply_hands_its_bytes_to_the_caller`.

### Explicit writes and pipelining

`write_bytes` writes an already validated command, BDAT chunk or SASL response
without reading a reply. `pipeline` writes a group of commands while reading
their replies in order, gives each reply to the caller as it arrives, including
those before an I/O error, and stops writing when the caller says so (after a
421). It also reports each command's index once its line and payload were
written and flushed, never after a write error: a caller learns that a group's
message-ending command (BDAT or BURL LAST) completed its write before the reply.
Upstream's `message_iter` writes and flushes the message before reading its
reply; the report is a synchronous call after that same flush, with no new
task, cancellation or ordering. Fork test:
`pipeline_reports_each_flushed_command_and_none_after_a_write_error`.
Boundless: `pipeline_preserves_order_when_the_server_waits_for_the_complete_group`,
`failed_pipeline_keeps_received_replies_available_without_replay`,
`pipeline_drains_early_replies_while_large_bdat_is_backpressured`,
`independent_exim_pipelining_chunking_dsn_and_partial_recipients`,
`a_pipeline_stopped_after_its_last_chunk_reports_it_sent`.

### DATA through the upstream codec

`write_data` sends a body read from the caller's reader, up to a byte bound,
through a private `DataEncoder`: upstream's dot-stuffing codec plus the body
validator below, so CRLF split across reads is handled. It uses the upstream
terminator and dot-stuffing implementations. Upstream
`message_iter` accepts raw bodies. `write_data` requires valid CRLF framing and
leaves retirement to the caller on input or I/O failure. Boundless
passes a body it already holds and retires on a failed write.
Fork unit tests: `data_encoder_handles_crlf_split_and_terminal_errors`,
`data_encoder_optional_bound_keeps_validation`. Boundless:
`partial_recipient_rejection_preserves_replies_and_data_is_dot_stuffed`,
`smtp_input_rejects_command_smuggling_and_data_normalization`.

It also reads the reply that decides the message (Boundless #4028). A server
may refuse a message before its end and close, or stop reading. Upstream
`message_iter` writes all of it before it reads, so the refusal is lost with
the failed write, or the write waits for a server that takes no more.
`write_data` reads while it writes, as `pipeline` does, and stops at a complete
reply. It reports the content as sent only once its terminator was written and
flushed. After a failed write it goes on reading: a dead transport ends the
read by itself, so no timer is needed, and without a reply the write error is
returned as upstream does. An end of input or a malformed reply during the body
is returned at once. The caller's deadline or cancellation still drops the
exchange and leaves retirement to the caller. No retry or close is added.
`pipeline` reads on after its write error in the same way.
Fork tests: `a_reply_during_data_decides_it_and_stops_the_writer`,
`a_reply_is_read_while_the_server_takes_no_more_data`,
`pipeline_reports_each_flushed_command_and_none_after_a_write_error`. Boundless:
`a_refusal_during_the_message_is_the_answer`.

### Shared body validation

`BodyValidator` checks CRLF framing, NUL, 8-bit use against the envelope
and an optional cumulative byte bound, incrementally and without
retaining the body. It is `Copy` so a caller can check a body's end without
giving up its state. Boundless validates text BDAT with it, with no dot
transparency and no assumption that chunk boundaries are line boundaries.
It sets no line length, like upstream: RFC 5321 section 4.5.3 lets a client
try more than 1,000 octets and the server judges (Boundless #3972).
Fork tests: `chunked_text_validation_has_no_dot_transparency_or_chunk_boundary_assumptions`,
`a_text_line_has_no_length_limit`.
Boundless: `text_bdat_uses_shared_validation_without_dot_stuffing`.

### No written bytes in tracing

With the `tracing` feature, upstream logs every written line, AUTH responses and
message bodies included. The connection logs the length of a write instead.
Boundless builds without `tracing`, but `write_bytes` exists for SASL
responses and `write_data` for bodies, so the redaction is what makes those
APIs safe for any build that enables it. Evidence:
`cargo check --no-default-features --features smtp-transport,tokio1,tracing`.


## History

The v0.11.26 rebase drops the local TLS test gate now provided upstream.
Keep upstream single-line checks for formatted commands. Boundless supplies
validated command bytes through the separate write and pipeline methods.
Its regression is `smtp_input_rejects_command_smuggling_and_data_normalization`.

2026-09-14: `BodyValidator::new` takes `Option<usize>`; `None` imposes no
cumulative byte bound, other checks unchanged.
2026-10-10: replies are returned without the raw bytes they were read from,
and `DataEncoder` became private to `write_data`.
2026-11-02: `pipeline` takes a `written(index)` report (Boundless #68).

2026-11-21: v0.11.24 supplies textless final replies, the DATA terminator,
the high-level bounded reply reader and the certificate dependency versions
previously carried for RUSTSEC-2026-0382 and RUSTSEC-2026-0383.

## Typed receive EOF for unfinished input

Upstream read_reply returns one unparsed response error for EOF, a cut line, malformed CRLF, parsing and framing limits. The patch retains a typed incomplete marker and the same zeroized response bytes at observed EOF, including a multiline continuation. Full lines with bad CRLF, UTF-8/parser errors and limits keep their existing paths. No command retry or teardown behavior changes.

The rule is that a reliable stream ending before required input completes reports a receive cut. The check point is AsyncSmtpConnection::read_reply. Boundless converts its typed native evidence through network::failure and keeps existing answer and end selection. The regression is protocols::smtp::tests::a_cut_reply_ends_the_connection_and_an_oversized_line_is_malformed. These tests are run with the Boundless integration change for #836.

Upstream submission is deferred under the owner's no-GitHub-writes instruction for this batch.

### Public API and upstream comparison

Error::is_response and UnparsedResponse::{bytes,complete} do not identify why
reply parsing stopped. In particular, EOF after valid multiline continuation
lines and an invalid complete response share that surface; complete describes
capture/framing truncation, not transport EOF. ResponseParser is private. A
Boundless reimplementation of SMTP reply parsing or a comparison with library
error prose would add another owner instead of recovering a typed fact. The
reader therefore exposes is_incomplete only when it actually observed EOF.

Injecting UnexpectedEof from a supplied stream is insufficient: read_until would return an I/O failure and discard the zeroized partial reply buffer, losing the existing captured-prefix and authentication-privacy behavior. The parser-owned marker preserves both.

Current upstream read_response/read_response_line also folds EOF and parser
failure into a response error. This fork's bounded read_reply preserves its own
total limit, parser, zeroization and raw-byte capture. Only observed empty
or unterminated EOF takes incomplete_response; full bad CRLF, invalid UTF-8,
malformed lines and limits keep their previous refusal. Authentication bytes
remain private. Command/pipeline writing, retries and teardown are unchanged.

Regression evidence: at eac00da1370fc88feab34c38ab81d6821facb1c3 on macOS arm64,
transport::smtp::client::async_connection::failure_tests::an_unread_reply_hands_its_bytes_to_the_caller
passed. Boundless protocols::smtp::tests::a_cut_reply_ends_the_connection_and_an_oversized_line_is_malformed,
eof_before_the_auth_reply_keeps_the_cut_and_authentication_private and the BURL
interrupted-pipeline test passed, including malformed/limit and private-auth controls.

### Private AUTH challenge lines

Boundless SMTP `authenticate` supplies its encoded SASL allowance through
`wire` for a challenge (RFC 4954 §4). Upstream through v0.11.26 has no
bounded reply-fact interface for this path. Read four bytes before selecting
a narrower token limit for `334 `. Keep the total bound, zeroization,
ordinary replies, multiline replies and pipeline reads unchanged. A valid
long challenge now reaches the mechanism. Overruns still return the same
unparsed-response error. EOF, I/O errors, cancellation, close, timeout and
retry behavior are unchanged.
`only_a_private_single_line_challenge_has_a_token_limit` checks an exact
fit, an overrun and the ordinary, multiline and rejection cases.

### Supplied replies with non-UTF-8 text (Boundless #3190)

The upstream async and blocking readers through v0.11.26 and f0fa9c2
reject an entire line on a UTF-8 error. The supplied reader inherited
that behavior. Reporting an accepted DATA as failed can lead to duplicate
mail. RFC 5321 section 4.2 bases the outcome on the reply code.

Keep the wire limit and CRLF checks on bytes. Feed the same parser a
replacement-character view and retain the exact text of affected lines
for Boundless smtp/wire.rs, shared by command, DATA and pipeline reads.
The parser still checks code syntax, separators, matching codes and the
last line before any callback. Discarded original bytes and temporary
replacement strings are zeroized. The AUTH caller keeps its private path.

Only text encoding ceases to be a receive error and reason for retirement.
Incomplete input, malformed replies, size limits, I/O errors, cancellation,
timeouts, close, pipeline interruption and retry policy are unchanged.
See reply_text_is_independent_of_framing_and_encoding, the raw failure and
lookahead tests and the supplied pipeline tests. Upstream contribution in
preparation. Recheck on upstream changes and remove this patch when
upstream provides the fix and lossless reply access.
