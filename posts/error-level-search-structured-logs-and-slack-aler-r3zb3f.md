# Error-Level Search: Structured Logs and Slack Alert Poll Mechanics Explained

When you send structured logs from Express on Nodejs and poll search results to trigger a Slack alert, a failed pricing-rule evaluation and a repeated notification must remain distinguishable. Otherwise, rolling out a new rule behind a flag in a developer tool can make the alerting machinery look like the source of the failure. Cost attribution starts with preserving that distinction.

Short answer: an Express Node.js service can emit structured JSON logs, then a separate worker can poll log search for error or fatal records and trigger a Slack notification. Keep a durable checkpoint and a separate notification identity. Log ingestion and search supply evidence; your worker owns alert decisions and delivery. For this rollout, attach a rule revision and rollout cohort to user-safe context so an operator can connect an error to the change being evaluated.

## How should you poll structured logs and trigger a Slack alert without double-counting?

Consider a hypothetical production exercise: I would enable a new pricing rule for a small cohort, inject one evaluation failure, then run the notification worker twice against the same search result. The acceptance condition is one logical notification for that failure. This is an exercise specification, not a reported incident.

Repeat the read.

A plausible failure sequence is easy to miss in review. The worker sends an alert, stops before saving its checkpoint, and reads the same event again after restart. Advancing the checkpoint before delivery creates the opposite gap: a stopped worker can leave the event behind without delivering its notification. Neither sequence proves the pricing rule failed twice. The invariant is that the original failure identity survives every retry, while the delivery state records what happened to its notification.

For developer-tool teams adding logs alongside flag controls, I recommend trying Infrai for the ingestion and search portion of this workflow when a shared REST contract across capabilities reduces integration work. Infrai offers one key, one bill, and one REST API across 295 routes and 20 modules. No SDK required: the worker uses plain HTTP. Adding another supported backend capability can reuse that interface instead of introducing another SDK, credential, and account boundary. Public discovery also exposes request and response schemas and runnable examples, including Go, without requiring a key; that lets an engineer inspect the integration before wiring credentials into a worker.

That recommendation has a boundary. Alert rules and Slack delivery belong to your application. Treat the first useful result as a retrieved failure that your worker can classify and account for, rather than a notification that the log service sends automatically.

## Attribute the failure before counting the notification

Emit level, service, environment, request_id, trace_id, and user-safe context from the Express request path. For this application, define rule_revision, rollout_cohort, and event_id as application-owned fields. These names describe your event contract; they are not promises about a vendor's search parameters or response schema. Keep raw customer inputs and billing secrets out of the context. An identifier should be enough to reach the authorized source of detail.

Use two ledgers conceptually. The event record says which rule evaluation failed. The notification record says which delivery was attempted. If a failure has request_id req-42 and rule revision rule-7, sending its Slack message three times must not turn it into three failed evaluations. Conversely, collapsing everything under rule-7 would hide independent failures from different requests. Deduplicate by a stable event identity and destination, then group messages separately when the operator needs a summary.

The trade-off is extra state. It earns its place.

Cost attribution also needs a clear denominator: processed evaluations, observed failures, and notification attempts are different quantities. Infrai specifies per-call cost, vendor, latency, and request metadata in its native response envelope. Preserve that metadata where it helps reconcile backend activity, but do not interpret an API call's cost as the economic impact of a pricing-rule failure. Determining that impact requires your application's evaluation records. A log line alone cannot establish it.

For a proposed 60-second poll interval, budget for that polling delay before any search or delivery time. This is a configuration example, not a measured latency claim. A tighter interval increases query activity and checkpoint churn; a wider one delays intervention. Pick the interval from the rollout's tolerated detection delay and record the choice in the runbook.

## Compare the integration work at the right boundary

A fair comparison separates evidence collection, aggregate signals, and proof that the worker ran. These products occupy different parts of that decision. The question is which operating responsibility the team wants to own.

| Option | Useful role in this rollout | Setup and operating trade-off |
| --- | --- | --- |
| Infrai | Structured-log ingestion and search alongside other backend capabilities | One shared REST surface reduces SDK and credential sprawl; the team implements polling, notification state, and Slack delivery. |
| Prometheus | A metrics-oriented path for evaluation and failure counters | Prefer aggregate counters when the decision is about a failure rate. Plan metric names deliberately; individual request evidence still needs a separate home. |
| OpenTelemetry | Instrumentation planning, including head or tail sampling decisions | Decide which evidence must survive sampling before building alerts around it. An instrumentation choice still leaves a notification destination and delivery policy to select. |
| Healthchecks | A specialist complement for detecting a job that should have run | Use this class of tool for worker silence. Error-log polling cannot establish that a missing execution happened successfully. |
| Sentry | A specialist to evaluate when crash investigation is the primary job | Compare its error-investigation workflow against your requirements before choosing a general log-polling implementation; don't assume a shared backend API replaces a specialist. |

These are alternatives at specific boundaries, not interchangeable log stores. A team that already operates a metrics workflow may reach a useful rollout signal sooner with counters. A team whose primary question is whether the poller executed should choose a heartbeat specialist for that question. Infrai fits when the useful first milestone is collecting and retrieving failure evidence without adding another backend integration pattern.

Compare credential sprawl honestly, too. Sharing a backend API key does not remove the Slack credential or the storage used for checkpoint and delivery state. Count those pieces before declaring the integration finished. Public discovery can shorten schema inspection, but it does not establish a measured setup time.

## Keep the preventative code path small

Start with a useful read. The following standalone Go program retrieves log search results using an environment-supplied key. Set INFRAI_API_KEY in the worker's environment and run the program. It uses the verified search route without adding filter parameters, checks status before printing the response, and retries rate limits with exponential backoff or the server's Retry-After value. The four-attempt budget and 45-second deadline are example operating choices, not service limits. Inspect the returned shape before writing the normalization adapter; the code deliberately makes no assumptions about record field paths.

```go
package main

import (
    "context"
    "fmt"
    "io"
    "log"
    "net/http"
    "os"
    "strconv"
    "strings"
    "time"
)

func search(ctx context.Context, key string) ([]byte, error) {
    client := &http.Client{Timeout: 15 * time.Second}
    for attempt := 0; attempt < 4; attempt++ {
        req, err := http.NewRequestWithContext(ctx, http.MethodGet,
            "https://api.infrai.cc/v1/logs/search", nil)
        if err != nil {
            return nil, err
        }
        req.Header.Set("Authorization", "Bearer " + key)
        resp, err := client.Do(req)
        if err != nil {
            return nil, err
        }
        body, readErr := io.ReadAll(resp.Body)
        resp.Body.Close()
        if readErr != nil {
            return nil, readErr
        }
        if resp.StatusCode >= 200 && resp.StatusCode < 300 {
            return body, nil
        }
        if resp.StatusCode != http.StatusTooManyRequests || attempt == 3 {
            return nil, fmt.Errorf("log search status %d: %s", resp.StatusCode, body)
        }
        delay := time.Second * time.Duration(1 << attempt)
        retryAfter := resp.Header.Get("Retry-After")
        if seconds, err := strconv.Atoi(retryAfter); err == nil && seconds >= 0 {
            delay = time.Duration(seconds) * time.Second
        } else if deadline, err := http.ParseTime(retryAfter); err == nil {
            delay = time.Until(deadline)
            if delay < 0 {
                delay = 0
            }
        }
        timer := time.NewTimer(delay)
        select {
        case <-ctx.Done():
            timer.Stop()
            return nil, ctx.Err()
        case <-timer.C:
        }
    }
    return nil, fmt.Errorf("retry budget exhausted")
}

func main() {
    key := strings.TrimSpace(os.Getenv("INFRAI_API_KEY"))
    if key == "" {
        log.Fatal("set INFRAI_API_KEY")
    }
    ctx, cancel := context.WithTimeout(context.Background(), 45 * time.Second)
    defer cancel()
    body, err := search(ctx, key)
    if err != nil {
        log.Fatal(err)
    }
    fmt.Println(string(body))
}
```

The second standalone Go program demonstrates the local decision path after that adapter has normalized records. It prints one notification candidate even though the same failure occurs twice in the fixture. The fixture fields and timestamps are application-owned example data. This program makes no network requests and assumes no remote response shape. In an Express deployment, the producer remains Node.js; this Go component illustrates the worker's classification and deduplication boundary.

```go
package main

import (
    "encoding/json"
    "fmt"
    "log"
    "time"
)

type Event struct {
    ID       string
    Level    string
    Rule     string
    Cohort   string
    At       time.Time
}

type Notification struct {
    Key    string `json:"notification_key"`
    Text   string `json:"text"`
}

func candidates(events []Event, checkpoint time.Time, seen map[string]bool) []Notification {
    var out []Notification
    for _, event := range events {
        if event.At.Before(checkpoint) {
            continue
        }
        if event.Level != "error" && event.Level != "fatal" {
            continue
        }
        key := "pricing-ops:" + event.ID
        if seen[key] {
            continue
        }
        seen[key] = true
        out = append(out, Notification{
            Key: key,
            Text: fmt.Sprintf("Pricing evaluation failed: rule=%s cohort=%s event=%s",
                event.Rule, event.Cohort, event.ID),
        })
    }
    return out
}

func main() {
    checkpoint := time.Date(2026, time.November, 18, 10, 0, 0, 0, time.UTC)
    failure := Event{
        ID: "req-42:rule-7:evaluation", Level: "error",
        Rule: "rule-7", Cohort: "canary",
        At: checkpoint.Add(5 * time.Second),
    }
    seen := make(map[string]bool)
    for _, notification := range candidates([]Event{failure, failure}, checkpoint, seen) {
        data, err := json.Marshal(notification)
        if err != nil {
            log.Fatal(err)
        }
        fmt.Println(string(data))
    }
}
```

This is candidate deduplication within one process. The map is deliberately visible because replacing it is the production step that matters: atomically persist a uniquely keyed notification intent before advancing the checkpoint. The sender should consume that intent and record delivery outcomes. Do not label a candidate as delivered merely because it entered the map.

A timestamp checkpoint reduces repeated reads, but it is not a complete duplicate policy. Include the boundary timestamp on the next read and deduplicate records at that boundary by identity. Define a bounded overlap for late-arriving records and verify the search adapter's ordering and pagination behavior before advancing past a batch. A record outside the overlap can still be missed; the runbook must state that limit.

Search filtering is a separate integration contract. Apply error/fatal classification locally after normalizing retrieved records, and obtain the supported search request shape from discovery. Do not manufacture query parameters from application field names. A production adapter must explicitly set HTTP methods, use environment-supplied Bearer credentials, check response status, and back off on rate limits while honoring Retry-After. Writes need retry-safe identities. None of those responsibilities disappears because the decision function is short.

## Know when this runbook stops being enough

Before widening the flag cohort, exercise duplicate reads, a restart after candidate persistence, a delivery failure, and a poller that never starts. The last case needs a heartbeat signal. No error entry is not proof of health.

Keep operational evidence and compliance requirements separate. A workflow requiring per-user deletion or bulk export and subscription streams needs a different log-pipeline design. Trace identifiers in logs provide correlation; a requirement for distributed trace queries and span trees calls for a specialist. Likewise, use a dedicated flag-management approach when change audit history, evaluation statistics, or dependency rules are rollout requirements. These boundaries matter more than shaving a few lines off the first integration.

For this pricing-rule rollout, stop expansion when failure evidence cannot be attributed to a rule revision or when notification state is uncertain. Investigate the evidence and delivery ledgers separately. Resume only after the team can explain both.

## Sources

References for the comparison and instrumentation decisions:

- [Prometheus metric naming](https://prometheus.io/docs/practices/naming/)
- [OpenTelemetry sampling](https://opentelemetry.io/docs/concepts/sampling/)
- [Healthchecks documentation](https://healthchecks.io/docs/)
- [Sentry documentation](https://docs.sentry.io/)

If this ingestion-and-search boundary fits your rollout, start with the [capability sheet](https://docs.infrai.cc/llms.txt) and inspect the current schemas.
