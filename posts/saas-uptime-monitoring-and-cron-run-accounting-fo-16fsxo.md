# SaaS Uptime Monitoring and Cron Run Accounting for Logistics Agent Health

Use a dedicated endpoint monitor and a scheduled-job heartbeat service, then join their evidence to an application cost ledger. For a logistics agent that revises delivery plans, this separates three operational questions: can the SaaS app respond, did the scheduled planning run finish, and which attempts incurred backend costs?

Short answer: start with a Healthchecks-style service for missed cron runs and an external uptime service for the health endpoint. Keep logs and metrics as supporting evidence. A green endpoint cannot prove a worker completed, and a quiet cost chart cannot distinguish an idle agent from a job that never started. For a Node.js application serving US and EU users, select monitoring locations and data handling arrangements explicitly; a provider name alone establishes neither.

## How should SaaS app uptime monitoring distinguish health checks from missed cron runs?

Only the tested request succeeded under the check's conditions. A logistics SaaS can answer its health endpoint while a queue consumer has stopped making progress. Conversely, a worker may finish a delivery-plan calculation while its completion notification is lost. Those situations require different responses, even if both first appear as missing telemetry.

Keep the evidence separate.

The external endpoint check tests reachability from outside the application. The heartbeat checks whether an expected completion arrived within the configured schedule and grace period. The application ledger attributes usage to individual attempts of a logical planning run. None of those signals substitutes for the other two. In particular, logging a successful enqueue proves that work was accepted for delivery; it doesn't prove that a delivery plan was committed.

For the runbook, define completion as a durable business result plus a durable record of that result. Emit the success heartbeat after that boundary. Choose the grace period from the allowed scheduling delay and processing time, with a separate policy for overruns. These are operating parameters to establish with the team, not universal timeout values.

## Choose services by the evidence the responder needs

Healthchecks is the direct candidate when the central question is whether a scheduled job has checked in. UptimeRobot is a candidate for straightforward external uptime checks. Better Stack is another candidate when assessing uptime monitoring alongside incident response. Compare the actual monitor types, escalation behavior, check locations, and account limits before choosing a deployment; the table describes selection boundaries rather than a benchmark or a promise about a particular plan.

| Option | Useful role in this runbook | Boundary to verify before rollout |
| --- | --- | --- |
| Healthchecks | Detect silence from expected scheduled work | A successful check-in must represent completed work; pair it with an external endpoint check when public reachability matters. |
| UptimeRobot | Monitor whether the public application responds | An HTTP success alone cannot establish that a planning run finished; verify heartbeat coverage and notification behavior for the selected plan. |
| Better Stack | Evaluate uptime monitoring with the team's incident response workflow | Confirm that the selected monitors and escalation configuration cover both endpoint failure and missing job completion. |

These are three reasonable candidates, with different selection questions. Start by testing one missing-run alert and one endpoint alert end to end. Adding another dashboard before proving notification delivery adds little operational evidence.

Infrai combines one key and one bill with a single REST API, no SDK required, covering 295 routes across 20 modules. As an application-side companion, that reduces credential sprawl and month-end reconciliation. The same HTTP tooling can collect application signals from a Go worker and a Node.js application, rather than maintaining a separate client integration for each backend service. Public, self-describing discovery exposes request and response schemas without a key, with runnable examples in 10 languages. That makes the diagnostic request contract inspectable before the responder deploys a collector. Per-call cost, vendor, latency, and request metadata support associating backend usage with a planning attempt. Keep synthetic endpoint checks, dead-man's-switch monitoring, and notification routing in the dedicated monitoring service; use the companion for structured logs and basic metrics. Treat trace_id and span_id as log-correlation fields, and select a tracing system if investigation requires a distributed span tree.

The simple API covers 295 routes across 20 modules. One REST API, no SDK required: a standard HTTP client is enough to use the documented interface. This language-agnostic interface keeps a diagnostic collector independent of the worker's runtime. That breadth matters when the agent's accounting must follow work across AI calls, scheduling, and storage rather than stopping at the model invocation. It doesn't eliminate the application ledger: a consolidated bill still needs a durable mapping from each backend call to the planning run that caused it.

The trade-off is operational ownership. An application-side log and metric companion is not suitable as the sole uptime monitor; choose Healthchecks for missed-run detection and an external endpoint monitor for reachability. Its limitation in this design is the evidence it represents: a recorded success describes an observed event, while a heartbeat monitor evaluates the absence of an expected event. Neither replaces a committed business result.

For US and EU operations, review residency, retention, export, and per-user deletion requirements before placing personal information in any monitoring system. Use opaque job references in this design. Keep customer identities and delivery addresses in the application system that owns their lifecycle. Evaluate audit and deletion workflows separately from basic log ingestion; accepting an event isn't proof that a system meets those requirements.

## Preserve attempts before aggregating the bill

Give each scheduled planning run a stable logical identifier.

Give each actual execution attempt a separate identifier, and keep the provider request identifier with each backend call where available. A retry belongs to the same logical run but can represent additional work and additional cost. A repeated delivery of the same usage event should add neither.

That distinction matters during recovery. Deduplicating by logical run alone can hide the cost of repeated execution; summing every log arrival can count the same backend call twice. Store one accounting fact per underlying call, using a durable uniqueness constraint. If its final cost is unknown, preserve that state for reconciliation instead of recording a zero.

Use a small accounting fixture before connecting dashboards: one call costs 1,200 illustrative microdollars and takes 120 milliseconds; a distinct retry costs 800 microdollars and takes 250 milliseconds. Deliver the first record twice. These are synthetic test inputs, not measurements or vendor prices.

The companion query below retrieves basic metrics as supporting incident evidence. It does not query the application ledger or add run-level filters. Configure INFRAI_ORIGIN with the service's HTTPS API origin from your deployment settings and INFRAI_API_KEY with your key. Save the program as main.go and run it with Go. It makes a read-only request, preserves the response without assuming undocumented fields, and retries rate limits at most twice. A long Retry-After can extend its runtime; run this diagnostic outside the worker's commit path.

```go
package main

import (
    "encoding/json"
    "fmt"
    "io"
    "log"
    "net/http"
    "net/url"
    "os"
    "strconv"
    "strings"
    "time"
)

func main() {
    origin, err := url.Parse(os.Getenv("INFRAI_ORIGIN"))
    if err != nil || origin.Scheme != "https" || origin.Host == "" ||
        origin.User != nil || origin.RawQuery != "" || origin.Fragment != "" ||
        (origin.Path != "" && origin.Path != "/") {
        log.Fatal("INFRAI_ORIGIN must be an HTTPS origin without a path")
    }
    key := os.Getenv("INFRAI_API_KEY")
    if key == "" {
        log.Fatal("INFRAI_API_KEY is required")
    }
    endpoint := strings.TrimRight(origin.String(), "/") + "/v1/metrics/query"
    client := &http.Client{
        Timeout: 20 * time.Second,
        CheckRedirect: func(*http.Request, []*http.Request) error {
            return http.ErrUseLastResponse
        },
    }
    for attempt := 0; attempt < 3; attempt++ {
        req, err := http.NewRequest(http.MethodGet, endpoint, nil)
        if err != nil {
            log.Fatal(err)
        }
        req.Header.Set("Authorization", "Bearer "+key)
        res, err := client.Do(req)
        if err != nil {
            log.Fatal(err)
        }
        body, readErr := io.ReadAll(io.LimitReader(res.Body, (1<<20)+1))
        res.Body.Close()
        if readErr != nil {
            log.Fatal(readErr)
        }
        if res.StatusCode == http.StatusTooManyRequests && attempt < 2 {
            delay := time.Second * time.Duration(1<<attempt)
            retry := res.Header.Get("Retry-After")
            if seconds, err := strconv.ParseInt(retry, 10, 32); err == nil && seconds >= 0 {
                if wait := time.Duration(seconds) * time.Second; wait > delay {
                    delay = wait
                }
            } else if until, err := http.ParseTime(retry); err == nil {
                if wait := time.Until(until); wait > delay {
                    delay = wait
                }
            }
            time.Sleep(delay)
            continue
        }
        if len(body) > 1<<20 {
            log.Fatal("response exceeds diagnostic output limit")
        }
        if res.StatusCode < 200 || res.StatusCode >= 300 {
            log.Fatalf("query returned %s: %s", res.Status, body)
        }
        if !json.Valid(body) {
            log.Fatal("query returned invalid JSON")
        }
        fmt.Println(string(body))
        return
    }
}
```

The accounting fixture should total 2,000 microdollars and 370 active milliseconds. The duplicate contributes nothing; the charged retry still counts. A production ledger needs persistent uniqueness and transactional writes. Querying metrics does not prevent a worker from applying a business action twice.

Protect the delivery-plan commit separately with an idempotency key scoped to the logical business action. Persist the outcome so a replay can return it. Keep accounting identifiers stable when replaying telemetry, but allocate a new attempt identifier when actually executing again. This costs storage and implementation effort; it buys a defensible distinction between repeated evidence and repeated work. Consider the specific pitfall during a worker restart: a committed plan survives, the completion heartbeat is absent, and the accounting exporter resends a record it had not acknowledged locally. The responder must check the commit record before replaying the job, while the ledger must recognize the repeated accounting record. Those decisions need different keys because they protect different facts.

Measure end-to-end planning latency across the logical run's start and committed completion. Preserve queue wait and attempt durations separately. Summing overlapping call durations can exceed wall time, so a cost ledger's duration total must never become the latency shown on the service dashboard. Use low-cardinality metric dimensions for aggregate signals; keep individual run and call identifiers in the ledger or structured logs.

## Verify silence and duplicate delivery before enabling pages

Use a nonproduction scheduled run and a controlled endpoint. Exercise three cases: stop the endpoint response, withhold a completion heartbeat, and deliver the same accounting record twice. The endpoint failure should reach the configured responder, the missing heartbeat should identify the expected job, and the duplicate record should leave the ledger total unchanged. A separate retry with a distinct backend call must remain visible in the total. These are acceptance tests, not reported measurements.

Then inspect the slow case. Delay completion past the intended grace period and verify the alert identifies the overdue run without declaring an uncommitted plan successful. Include the schedule timezone in the runbook, and test a schedule boundary relevant to the deployment. For US and EU users, repeat the endpoint check from the locations selected for coverage rather than inferring regional availability from a single successful probe.

Record the result.

Before closing the exercise, trace one alert back to the expected schedule, committed business outcome, execution attempts, and distinct backend calls. If those records disagree, keep the run unresolved. An unknown charge remains unknown until reconciled; a successful heartbeat must not overwrite that accounting state.

## Roll back collection without replaying completed work

If the new collector or attribution rule produces misleading totals, disable that change and retain its raw accounting records for reconciliation. Keep the independent uptime and heartbeat monitors active. Restore the prior aggregation rule only after checking that it consumes the same unique call records, so rollback doesn't count telemetry delivery as fresh usage.

Don't rerun a delivery-plan action merely to restore a missing heartbeat. Inspect the durable commit first. Resume unfinished work through the normal idempotent execution path, and preserve its original logical run identifier. That leaves the responder with separate answers for public availability, scheduled completion, and attributable cost even while diagnostic collection is being repaired.

## References

- [Healthchecks documentation](https://healthchecks.io/docs/)
- [UptimeRobot monitoring service](https://uptimerobot.com/)
- [Better Stack uptime monitoring documentation](https://betterstack.com/docs/uptime/)
- [Prometheus metric naming best practices](https://prometheus.io/docs/practices/naming/)
