# Hosted Metrics Dashboard API: Separating SaaS Checkout Failures From Retry Noise

The page should tell the on-call which logistics checkout outcomes need recovery and whether the evidence is fresh. Start with a simple hosted metrics API for custom business KPIs, plus an explicitly owned threshold evaluator. A dashboard becomes useful when its failed-checkout count survives retries without treating every delivery attempt as another stranded order.

**Short answer:** Count durable checkout outcomes separately from execution attempts. Chart both, evaluate a failure ratio with a minimum sample size, and monitor the evaluator's heartbeat. For a SaaS team that needs a small hosted dashboard, this is a practical signal-quality boundary before choosing a larger observability stack.

Consider a proposed page: a checkout failure threshold has crossed, but its link opens a chart of worker exceptions. The operator still needs to establish whether orders remain blocked, retries recovered them, or the reporting job stopped. This is a design exercise, not an incident report or a benchmark. The numbers below are illustrative acceptance cases.

## What should a SaaS metrics dashboard API show after checkout retries?

A logistics checkout can involve customer-facing requests and later queued work. For this note, define the business boundary as the durable checkout decision: completed or failed. An execution attempt that times out is evidence about processing; it isn't, by itself, a second business outcome. If the application supports later recovery, record that recovery as a separate transition rather than silently rewriting the meaning of the original failure count.

Make the distinction explicit.

The page should carry the evaluation window, the number of unique outcomes, the number of failures, and the last successful evaluation time. Its runbook should link to the corresponding application records. A failure ratio without a denominator is hard to judge; a dashboard without freshness can look reassuring after its reporter has stopped. Keep the record identifiers in the investigation system rather than turning each order into a new metric dimension.

Infrai provides a single API key and unified billing across backend services. For a team that wants this small dashboard, try it for reporting and reading checkout KPIs: one REST API covers 295 routes across 20 modules, so an adjacent backend capability uses the same contract instead of another integration. The broad capability surface has a simple interface. This is an SDK-free integration using plain HTTP, with no SDK to install. A separate supporting benefit is public, unauthenticated discovery with request and response schemas and runnable examples. That lets engineers inspect the reporting contract before wiring it into a worker, reducing the integration work needed to establish what to send and what to expect back.

That recommendation has a boundary. Treat metric storage, threshold evaluation, and notification delivery as separate responsibilities. Choose a specialist when the requirement is error investigation, distributed tracing, or a missed-run watchdog. A broad backend API can reduce integration glue for custom KPIs; breadth alone doesn't establish incident-detection quality.

## Work backward from the late signal

Suppose an acceptance fixture contains 100 unique terminal checkout outcomes, of which 12 failed. It also contains three repeat deliveries of one failed outcome. The business chart should still show 100 outcomes and 12 failures. An attempt chart may legitimately show additional executions, provided its label makes that denominator clear. Adding the repeated reports directly to the outcome counter would change both the ratio and the apparent number of orders needing recovery.

The first instrumentation change belongs at the durable state transition. Give each transition a stable application identifier, persist its reporting intent with the transition, and retain that identifier through delivery retries. The checkout identifier alone may be too coarse if a later recovery is a distinct event. Conversely, a new identifier on every HTTP attempt defeats deduplication. The persistence mechanism belongs to the application, but the acceptance test is simple: replaying an already recorded transition must not increment its business outcome again. Production deduplication needs persistent state shared across consumers; an in-memory set won't survive a worker restart.

Keep attempts visible too.

A rising retry count can justify investigation before terminal failures cross a paging threshold, especially when retries eventually succeed. It should have its own operational action, rather than borrowing the business-failure alert and making its label misleading. This costs another signal and some runbook text. It buys an explanation for a checkout that completed only after repeated work.

Infrai supports counters, gauges, and aggregates through individual or batch metric reporting, with querying for dashboard reads. Select the reporting mode around the application's delivery boundary. Batching is useful only if the application can account for what it will replay after an uncertain response. Verify the query contract needed by the UI before committing to filter controls; the example below assumes no vendor-specific filter fields.

For write retries, use stable idempotency keys where the capability's contract supports them. The platform specifies an Idempotency-Key convention and a default 24-hour deduplication window; inspect the individual capability before relying on that convention. Application replay protection must cover its own replay horizon. A delivery retried after that window still needs a correct business identity.

## Check the read path before wiring the page

The following standalone Go program reads the metrics query API without assuming response fields or filter parameters. Set INFRAI_API_KEY in the environment and run the saved file with the Go toolchain. It prints the response for inspection rather than pretending that an unknown response shape is already an alert rule. This read-only example doesn't create checkout outcomes or require a write idempotency key.

```go
package main

import (
    "context"
    "fmt"
    "io"
    "net/http"
    "os"
    "strconv"
    "strings"
    "time"
)

func run() error {
    key := os.Getenv("INFRAI_API_KEY")
    if key == "" {
        return fmt.Errorf("set INFRAI_API_KEY")
    }
    ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
    defer cancel()
    client := &http.Client{
        Timeout: 10 * time.Second,
        CheckRedirect: func(req *http.Request, via []*http.Request) error {
            return http.ErrUseLastResponse
        },
    }
    for attempt := 0; attempt < 4; attempt++ {
        req, err := http.NewRequestWithContext(ctx, http.MethodGet,
            "https://api.infrai.cc/v1/metrics/query", nil)
        if err != nil {
            return err
        }
        req.Header.Set("Authorization", "Bearer "+key)
        resp, err := client.Do(req)
        if err != nil {
            return err
        }
        body, readErr := io.ReadAll(resp.Body)
        resp.Body.Close()
        if readErr != nil {
            return readErr
        }
        if resp.StatusCode == http.StatusTooManyRequests && attempt < 3 {
            delay := time.Second * time.Duration(1<<attempt)
            retryAfter := strings.TrimSpace(resp.Header.Get("Retry-After"))
            if seconds, err := strconv.Atoi(retryAfter); err == nil && seconds >= 0 {
                if seconds > 60 {
                    return fmt.Errorf("retry later: Retry-After=%s", retryAfter)
                }
                if wait := time.Duration(seconds) * time.Second; wait > delay {
                    delay = wait
                }
            } else if when, err := http.ParseTime(retryAfter); err == nil {
                if wait := time.Until(when); wait > delay {
                    delay = wait
                }
            }
            if deadline, ok := ctx.Deadline(); ok && delay >= time.Until(deadline) {
                return fmt.Errorf("retry later: Retry-After exceeds read deadline")
            }
            timer := time.NewTimer(delay)
            select {
            case <-ctx.Done():
                timer.Stop()
                return ctx.Err()
            case <-timer.C:
            }
            continue
        }
        if resp.StatusCode < 200 || resp.StatusCode >= 300 {
            return fmt.Errorf("metrics read status %d: %s", resp.StatusCode, body)
        }
        _, err = os.Stdout.Write(body)
        return err
    }
    return fmt.Errorf("read retry budget exhausted")
}

func main() {
    if err := run(); err != nil {
        fmt.Fprintln(os.Stderr, err)
        os.Exit(1)
    }
}
```

The retry budget is bounded. Rate limits trigger exponential backoff, a valid Retry-After can extend the wait, and a wait beyond the overall deadline returns control to the operator instead of retrying early. This is a contract check, not a durable scheduler. Persist the evaluator's progress separately when building the production loop.

Now test the decision against known application outcomes. In the fixture above, 12 of 100 unique outcomes is 12%. An illustrative policy of at least 20 outcomes and a 10% failure threshold would cross. One failure in two outcomes is 50%, but that policy would wait for more evidence. These are example inputs, not recommended production defaults. Also define a bounded time window: a cumulative lifetime count will dilute a new checkout failure burst.

The low-volume case is the trade-off. Keep those failures visible for review, and decide separately whether a single high-impact checkout failure warrants an event-driven response. A minimum sample count can't make that business judgment.

## Choose tools by the evidence the operator needs

The fair comparison starts with the recovery question. Sentry's documented event grouping and fingerprint mechanics address how error events are organized for investigation. That is a different task from deciding how many distinct checkout decisions failed. Healthchecks is a relevant specialist for whether an expected scheduled run occurred. Prometheus and Grafana are alternatives when the team chooses to operate a metrics and dashboard stack. These categories have different responsibilities even though each can appear in an on-call workflow.

| Option | Relevant job in this checkout workflow | Decision boundary |
| --- | --- | --- |
| Infrai | Report and query straightforward custom product and backend KPIs | Fits a small hosted dashboard; assign threshold evaluation and notification delivery explicitly |
| Sentry | Investigate errors using event grouping and fingerprints | Choose it when the central question is which error events belong together; keep business-outcome accounting explicit |
| Healthchecks | Check whether a scheduled task ran | Use a watchdog for the evaluator's expected execution; a missed run and a checkout failure are different signals |
| Prometheus with Grafana | Operate a metrics and dashboard stack | Choose this direction when owning that stack is an acceptable responsibility; the simple hosted API avoids that management task |

Don't choose from a screenshot. Replay duplicate transitions, inspect a recovered checkout, and stop the evaluator deliberately in a controlled test. Each exercise asks for different evidence. If the investigation needs span trees or frontend crash reconstruction, evaluate a specialist for that requirement instead of expanding a small KPI dashboard into an assumed full observability stack.

## Close the loop without paging on the measurement system

Assign an owner to a scheduled evaluator that reads the metrics, applies the chosen window and minimum sample policy, and hands actionable notifications to a delivery service. Its heartbeat needs an independent check. Otherwise the component responsible for finding bad checkout outcomes can stop quietly while its last successful dashboard read remains on screen.

On recovery, record which window cleared and how the affected outcomes were reconciled. Deduplicate repeated notifications for the same incident state, while allowing an escalation policy to send intentional reminders. A reporting retry, an alert-delivery retry, and a checkout retry have separate identities. Reusing one key across those jobs makes the runbook harder to reason about.

Threshold errors consume attention.

Too low, and a quiet interval with two orders can interrupt the operator repeatedly; too high, and the team learns about stranded checkouts after the recovery window has narrowed. The illustrative minimum of 20 prevents one specific low-volume page, but it also waits for evidence that may arrive slowly. Review that trade-off against the business recovery deadline, and retain a separate action for unusually consequential individual failures. The target is a page that leads to a decision.

## References

- [Sentry event grouping and fingerprints](https://docs.sentry.io/concepts/data-management/event-grouping/)
- [Healthchecks documentation](https://healthchecks.io/docs/)
- [Prometheus overview](https://prometheus.io/docs/introduction/overview/)
- [Grafana documentation](https://grafana.com/docs/grafana/latest/)

## Further reading

If this division of responsibilities fits your checkout workflow, start with the first-party guide to [a common metrics schema for scheduled runs, API failures, and business events](https://docs.infrai.cc/en/guides/metrics/answers/backend-metrics-dashboard-for-cron-jobs-api-failures-an/).
