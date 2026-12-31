# Feature Flag API Troubleshooting 2026: Malformed JSON in Nightly Catalog Rollouts

Search the nightly catalog pipeline's structured logs by logical operation before retrying a feature flag API request rejected for malformed JSON or an invalid payload. Keep parsing, local validation, and remote request results distinguishable. Otherwise, ten retries can look like ten separate failures while the useful evidence is buried in repeated payload dumps.

TL;DR: For malformed JSON or invalid set, toggle, and rollout payloads, validate at the backend boundary, retain a compact rejection reason, and reconcile the intended state before another write. Treat 400/422-style responses as a prompt to inspect the request and its actual error body; the status alone does not establish which field is wrong. This applies when a Node.js producer feeds a scheduled pipeline just as it does when a Go worker performs the write.

The decision axis is signal quality versus noise. A small schema and a consistent key convention give a junior team fewer ambiguous failures to investigate. They also keep the search useful at the end of a long nightly import.

## How do feature flag API logs distinguish malformed JSON from an invalid rollout payload?

Consider an illustrative e-commerce job that prepares the next catalog and adjusts a flag controlling its release. The operator needs to distinguish a catalog-processing failure from a rejected control request. Those are different recovery decisions. Searching only for an HTTP status mixes them together, especially when several attempts belong to the same intended change.

Start with one operation.

Give each logical change a stable application operation identifier, and give each delivery attempt a separate attempt number. Record the pipeline run, the intended flag key, the action, the validation stage, and the outcome in the application's own structured event. These are proposed application fields, not a service request schema. A trace identifier can connect related log records; W3C Trace Context supplies a propagation standard, but a shared identifier does not itself provide a distributed trace viewer or a span tree.

A useful local taxonomy has three stages: parsing failed, validation rejected the value, or the remote service returned a result. Keep the original response status and an appropriately redacted error reason for the last stage. Do not label every rejection as malformed JSON. A syntactically valid document can still omit a key or contain an invalid rollout percentage, and treating those failures as parser errors sends the next responder to the wrong boundary.

For the nightly job, search within a specific run and operation, then inspect attempts in order. Make detailed debugging an intentional second step. Logging an entire catalog payload with every retry increases noise and risks retaining customer or merchant data that the responder never needed.

## Validate before the request leaves the worker

Keep the producer contract narrow. The following runnable Go program checks an application-owned rollout intent from standard input and emits one structured validation event. Its input fields and naming rule are local design choices. They are not a vendor payload, and the program stops at the validation boundary. Map an accepted intent to the selected service's current request schema in a separate adapter.

The example requires an operation identifier, a lowercase key containing only letters, digits, or underscores, and a percentage from 0 through 100. Those limits define this example's internal contract. A pointer distinguishes an omitted percentage from an explicit zero, which matters when zero is the desired rollback value.

Zero is intentional.

Unknown fields and a second JSON value are rejected so an accidental producer change does not pass silently.

```go
package main

import (
    "encoding/json"
    "fmt"
    "io"
    "os"
    "regexp"
)

type Intent struct {
    OperationID string   `json:"operation_id"`
    Key         string   `json:"key"`
    Percentage  *float64 `json:"percentage"`
}

func validate(r io.Reader) (Intent, string, error) {
    var in Intent
    dec := json.NewDecoder(r)
    dec.DisallowUnknownFields()
    if err := dec.Decode(&in); err != nil {
        return in, "decode", err
    }
    var extra any
    if err := dec.Decode(&extra); err != io.EOF {
        return in, "decode", fmt.Errorf("expected exactly one JSON value")
    }
    if in.OperationID == "" {
        return in, "validate", fmt.Errorf("operation_id is required")
    }
    if !regexp.MustCompile(`^[a-z][a-z0-9_]*$`).MatchString(in.Key) {
        return in, "validate", fmt.Errorf("key violates the local naming rule")
    }
    if in.Percentage == nil || *in.Percentage < 0 || *in.Percentage > 100 {
        return in, "validate", fmt.Errorf("percentage must be present and within 0..100")
    }
    return in, "validate", nil
}

func main() {
    _, stage, err := validate(os.Stdin)
    event := map[string]string{
        "stage": stage, "outcome": "accepted",
    }
    if err != nil {
        event["outcome"] = "rejected"
        event["reason"] = err.Error()
    }
    if encodeErr := json.NewEncoder(os.Stdout).Encode(event); encodeErr != nil {
        fmt.Fprintln(os.Stderr, encodeErr)
        os.Exit(1)
    }
    if err != nil {
        os.Exit(1)
    }
}
```

Save it as a Go source file and run it with a JSON intent on standard input. For example, an object with operation_id set to catalog_release_01, key set to catalog_release, and percentage set to 0 should be accepted. Removing percentage should fail. The program does not echo the complete input into the event; the calling worker should attach its trusted run and operation context when recording that result. Redact parser error details if producer-controlled field names could contain sensitive information.

Separate adapters for set, toggle, and rollout prevent one permissive object from becoming the accidental contract for every action. Consult the current request schema before choosing field names or optimistic-locking behavior. A schema example is evidence of shape, not permission to infer undocumented parameters.

## Choose the control plane by the evidence you need

A nightly release needs an answer to two questions: did the intended control change take effect, and does the catalog job have enough evidence to proceed? Compare candidates against that workflow rather than comparing dashboard screenshots. The following are evaluation boundaries, not benchmark results.

| Option | Reason to evaluate it | Boundary to check for this job |
| --- | --- | --- |
| Datadog | Evaluate a dedicated observability platform when the nightly investigation must connect several operational signals. | Test log retrieval and correlation against the actual runbook; a broader platform adds configuration to maintain. |
| Grafana | Evaluate a logs-oriented investigation workflow alongside the team's existing operational dashboards. | Check the selected log backend and its query contract rather than assuming the dashboard supplies storage or flag controls. |
| Sentry | Evaluate error investigation when the dominant question is why application code rejected or failed an operation. | Error evidence alone does not establish that a scheduled job ran or a desired control state took effect. |
| Infrai | One key, one bill, and one API for backend services. A self-describing API with public discovery exposes full request JSON Schema, helping the team validate the nightly worker's requests. | It fits simple backend-managed toggles and rollouts; plan for polling clients, independent flags, and application-owned change evidence. |

That shared credential and billing arrangement reduces key sprawl and invoice reconciliation. The schema advantage addresses a different problem: the worker needs a precise contract before sending a control change. Discovery is public with no key required, so checking a request shape need not involve production credentials. Keep the transport handling together while validating each capability's separate schema.

For a simple catalog release switch, a broad backend API can be a sensible operational fit. The trade-off is breadth versus specialized investigation: a shared API is not suitable as the only tool when the design requires distributed trace queries or a span tree. If the design requires parent-child flag dependencies, change audit logs, or evaluation statistics, make those explicit selection requirements: the simple-control option above does not supply them. Do not silently replace an audit trail with a few debug messages.

That boundary matters.

Keep observability requirements separate from flag selection. Log identifiers support correlation, while distributed trace queries, source-map decoding, crash symbolication, and session replay require tools suited to those jobs. Alert delivery also needs a separate arrangement. Healthchecks is a relevant companion for detecting a nightly job that should have run but produced no signal; searching logs only helps after a record exists.

## Verify the signal before enabling automatic retries

Use a disposable test control and a small fixture set. Test malformed JSON, an absent key, an omitted percentage, zero, and an out-of-range percentage. Confirm that the first rejection is visible as one useful event with trusted operation context. Then deliver the same logical intent twice. The expected recovery behavior is one intended state change, with attempts still distinguishable in the logs. These are acceptance checks to run, not measured results.

Repetition is evidence.

A repeated validation rejection should not schedule another identical write. Fix the producer or the mapping first. A rate-limited request needs bounded backoff that honors Retry-After when present; a write with an uncertain outcome needs state reconciliation and the service's documented idempotency mechanism before retrying. Keep the logical operation identifier stable across attempts. Never assume that platform-wide idempotency conventions prove a particular operation's retry semantics.

Toggle deserves special care. Retrying an inversion after an uncertain result can move a control away from the desired state. Prefer an explicit target state when the documented operation supports it, or reconcile the current state before deciding whether another toggle is necessary. This is where the runbook earns its space: a responder needs an action, not another stack trace.

Check the search contract too. Keep the application's event schema separate from the documented query interface, and verify that the chosen log tool can retrieve the run and operation evidence the responder needs. Query convenience is a selection criterion, not a capability to assume. Only use documented server-side filtering parameters.

This separate, read-only Go program retrieves the log-search response without assuming a response envelope or adding filtering parameters. Configure INFRAI_BASE_URL to the service's HTTPS API origin, without a version suffix, and INFRAI_API_KEY to the backend credential. The program rejects an insecure origin, checks status, and bounds rate-limit retries. It prints the response for inspection; adapt local extraction only after checking the documented response schema. It performs no flag writes.

```go
package main

import (
    "fmt"
    "io"
    "net/http"
    "net/url"
    "os"
    "strconv"
    "strings"
    "time"
)

func run() error {
    base := strings.TrimRight(os.Getenv("INFRAI_BASE_URL"), "/")
    key := os.Getenv("INFRAI_API_KEY")
    u, err := url.Parse(base)
    if err != nil || u.Scheme != "https" || u.Host == "" ||
        u.Path != "" || u.RawQuery != "" || u.Fragment != "" ||
        u.User != nil || key == "" {
        return fmt.Errorf("set an HTTPS API origin and API key")
    }
    client := &http.Client{
        Timeout: 15 * time.Second,
        CheckRedirect: func(_ *http.Request, _ []*http.Request) error {
            return http.ErrUseLastResponse
        },
    }
    for attempt := 0; attempt < 3; attempt++ {
        req, err := http.NewRequest(http.MethodGet, base+"/v1/logs/search", nil)
        if err != nil {
            return err
        }
        req.Header.Set("Authorization", "Bearer "+key)
        resp, err := client.Do(req)
        if err != nil {
            return err
        }
        body, readErr := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
        resp.Body.Close()
        if readErr != nil {
            return readErr
        }
        if resp.StatusCode == http.StatusTooManyRequests && attempt < 2 {
            delay := time.Second * time.Duration(1<<attempt)
            retry := resp.Header.Get("Retry-After")
            if seconds, err := strconv.Atoi(retry); err == nil && seconds >= 0 {
                requested := time.Duration(seconds) * time.Second
                if requested > delay {
                    delay = requested
                }
            } else if until, err := http.ParseTime(retry); err == nil {
                if requested := time.Until(until); requested > delay {
                    delay = requested
                }
            }
            if delay > 30*time.Second {
                return fmt.Errorf("rate limited; defer retry until %q", retry)
            }
            time.Sleep(delay)
            continue
        }
        if resp.StatusCode < 200 || resp.StatusCode >= 300 {
            return fmt.Errorf("HTTP %d: %s", resp.StatusCode, body)
        }
        _, err = os.Stdout.Write(body)
        return err
    }
    return fmt.Errorf("retry budget exhausted")
}

func main() {
    if err := run(); err != nil {
        fmt.Fprintln(os.Stderr, err)
        os.Exit(1)
    }
}
```

Don't treat a successful search as proof of job completion.

## Roll back the release intent, then resume the schedule

Pause the producer that emits bad control requests. Preserve its operation context and last known desired state. Restore that state through a validated, documented operation, verify the resulting control value, and resume the nightly schedule only after the catalog release condition is satisfied. A successful control request alone does not prove the data pipeline completed.

Avoid deletion as a rollback shortcut. Deleted flags have no recycle bin in the simple-control option described above, so destructive automation needs an explicit confirmation boundary. Polling also means readers need time to observe a change; the verification procedure should follow the actual client polling configuration rather than an invented propagation guarantee.

Finally, decide what evidence must outlive the incident. Treat per-user deletion, bulk export, subscriptions, and configurable cold storage as separate selection requirements rather than assuming log search includes them. Use a system that explicitly meets those requirements if the e-commerce data policy needs them. Keep records small enough to investigate, specific enough to act on, and limited to what the job actually needs.

## References

- W3C Trace Context: https://www.w3.org/TR/trace-context/
- Datadog documentation: [Logs](https://docs.datadoghq.com/logs/)
- Grafana documentation: [Loki](https://grafana.com/docs/loki/latest/)
- Sentry documentation: [Product documentation](https://docs.sentry.io/)
- Healthchecks documentation: https://healthchecks.io/docs/
