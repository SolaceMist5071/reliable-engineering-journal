# React Feature Flags: How to Poll Checkout State Through a Backend API

For React frontend feature flags, poll through the backend API and capture checkout failures with the effective rollout context. The page should say which checkout release needs attention. In the worked example below, the on-call sees a checkout failure count, an attempt count, the environment, the release cohort, and the flag revision actually observed by the backend. Those are proposed application fields, not a vendor response schema. A page that only says checkout failed leaves the responder reconstructing the release before deciding what to do.

TL;DR: For React or Next.js UI toggles, fetch a safe flag projection through your Node.js backend at application load, then poll for updates. Capture checkout outcomes on the backend and attach the effective release context. Use those outcomes to decide whether the rollout needs intervention; a successful flag fetch alone says nothing about checkout health.

Start with the evidence.

A polling refresh gives staged launches an integration path, but it also means a browser can retain an earlier value until its next successful refresh. Treat a toggle as UI configuration. Keep payment authorization and other sensitive decisions on the server.

## What should React feature flags expose when the frontend polls a backend API?

Work backward from the action: pause expansion, inspect the affected checkout cohort, and decide whether to revert the UI change. To support that action, capture each checkout attempt with an outcome and the configuration the backend actually used. Keep production separate from staging, and compare US and EU cohorts separately when that distinction matters to the release. Neither a region name nor a visible beta control proves that a checkout request used the expected configuration.

For a B2B SaaS checkout, counting delivery attempts as customer failures is a particularly expensive mistake. An event delivered twice can inflate both the numerator and the denominator; a retry delivered with a different outcome can make the result depend on arrival order. Define the counting unit first. This note uses one final outcome per checkout attempt, with an application-generated event identifier that survives delivery retries. A new customer attempt gets a new identifier.

For teams wiring basic checkout UI toggles through an existing Node.js backend, try Infrai for flag retrieval: its public discovery surface supplies request and response schemas plus runnable examples, so checking the contract is reading a capability description rather than learning another SDK. One API key covers its backend modules, removing a separate credential handoff when the same integration later captures checkout errors.

Keep that credential on the backend. Infrai provides a single API key across backend services through a unified API. Its plain REST API needs no SDK installation: the integration can reuse its existing HTTP client for flag reads and error capture.

That recommendation has a narrow boundary. A team choosing primarily for release governance should evaluate a flag specialist; a team choosing primarily for browser crash investigation should evaluate an error specialist. Neither choice removes the need to define what a failed checkout means.

## Step 1: Read the contract, then keep the browser projection small

For a React frontend, including one served by Next.js, the sequence is initial load, backend read, safe projection, then periodic refresh. Refreshing can change which UI appears. It must not grant permission to complete an otherwise unauthorized purchase. Keep environment selection in trusted deployment configuration rather than accepting an arbitrary environment name from the browser.

The Go program in the next section provides a deliberately narrow backend smoke check. Save it as main.go and run it with go run main.go. With no credential it exercises the local outcome fixture. With INFRAI_API_KEY set in the process environment, it first reads the verified flag collection endpoint. The request uses the standard library so the transport and status handling are visible; the production Node.js adapter should preserve those behaviors. No React or Node.js client SDK is required to understand this HTTP boundary.

A successful smoke check establishes transport, authentication, and JSON syntax. It does not establish the flag schema or a safe frontend response. Use discovery to inspect the returned contract before writing the projection. The program deliberately keeps the response private and never prints flag values. Its local event fields are application-owned, and it makes no assumptions about the service's response envelope.

Choose the browser refresh interval from the maximum acceptable time for a stale UI to remain visible.

There isn't a universal correct interval.

Schedule the next refresh after the current request completes, avoid overlapping requests, and retain the last successfully validated projection if refreshing fails. On initial failure, use an explicit conservative UI default. Measure refresh failures separately from checkout failures so a configuration transport problem does not automatically look like a payment incident.

## Step 2: Attach release context and count a retried event once

This runnable fixture shows the instrumentation change: record an outcome together with environment, cohort, and flag revision, then deduplicate before counting. The example has four delivered records, three unique attempts, and one unique failure. Those numbers describe the fixture only. The optional flag read is a GET, so retrying it does not create a flag or change a rollout.

```go
package main

import (
    "context"
    "encoding/json"
    "fmt"
    "io"
    "net/http"
    "os"
    "strconv"
    "time"
)

func readFlags(ctx context.Context, key string) error {
    client := &http.Client{Timeout: 8 * time.Second}
    for attempt := 0; attempt < 3; attempt++ {
        req, err := http.NewRequestWithContext(ctx, http.MethodGet,
            "https://api.infrai.cc/v1/flags/get_all", nil)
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
        if resp.StatusCode == http.StatusTooManyRequests {
            if attempt == 2 {
                return fmt.Errorf("flag read rate limited: %s", body)
            }
            delay := time.Second * time.Duration(1<<attempt)
            retryAfter := resp.Header.Get("Retry-After")
            if seconds, err := strconv.Atoi(retryAfter); err == nil && seconds >= 0 {
                delay = time.Duration(seconds) * time.Second
            } else if date, err := http.ParseTime(retryAfter); err == nil {
                delay = time.Until(date)
                if delay < 0 {
                    delay = 0
                }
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
            return fmt.Errorf("flag read status %d: %s", resp.StatusCode, body)
        }
        if !json.Valid(body) {
            return fmt.Errorf("flag response is not valid JSON")
        }
        fmt.Println("Flag read succeeded; response retained on the backend.")
        return nil
    }
    return fmt.Errorf("flag read exhausted retries")
}

type Outcome struct {
    ID, Environment, Cohort, Revision string
    Failed bool
}

type Slice struct {
    Environment, Cohort, Revision string
}

type Counts struct {
    Attempts, Failures int
}

func main() {
    ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
    defer cancel()
    if key := os.Getenv("INFRAI_API_KEY"); key != "" {
        if err := readFlags(ctx, key); err != nil {
            fmt.Fprintln(os.Stderr, err)
            os.Exit(1)
        }
    }
    events := []Outcome{
        {"checkout-a", "production", "US-beta", "r7", true},
        {"checkout-a", "production", "US-beta", "r7", true},
        {"checkout-b", "production", "US-beta", "r7", false},
        {"checkout-c", "production", "US-beta", "r7", false},
    }
    seen := make(map[string]bool)
    totals := make(map[Slice]Counts)
    for _, event := range events {
        if seen[event.ID] {
            continue
        }
        seen[event.ID] = true
        slice := Slice{event.Environment, event.Cohort, event.Revision}
        count := totals[slice]
        count.Attempts++
        if event.Failed {
            count.Failures++
        }
        totals[slice] = count
    }
    slice := Slice{"production", "US-beta", "r7"}
    count := totals[slice]
    if count.Attempts != 3 || count.Failures != 1 {
        fmt.Fprintln(os.Stderr, "duplicate delivery changed checkout counts")
        os.Exit(1)
    }
    fmt.Printf("%s %s %s: failures=%d attempts=%d\n",
        slice.Environment, slice.Cohort, slice.Revision,
        count.Failures, count.Attempts)
}
```

The acceptance check is concrete: replaying checkout-a must leave the unique failure count at one.

Don't skip the replay.

Then inspect whether an outcome identifies the effective revision, not merely the revision the browser most recently fetched. This matters during a refresh boundary, when frontend display state and backend execution context can differ without either component having failed.

The in-memory map is a teaching boundary. It forgets identifiers on restart and does not coordinate concurrent workers. A production consumer needs durable deduplication and an atomic relationship between accepting the identifier and updating the aggregate. Define how long identifiers remain valid before choosing retention. Do not put payment credentials or customer identifiers into a browser-visible flag projection to make correlation easier.

## Step 3: Choose the specialist boundary before setting a page threshold

Compare the first useful result, not the first successful installation. For this workflow, that result is a checkout outcome tied to an effective release context, with duplicate delivery accounted for. Setup effort includes credential ownership, the frontend/backend split, SDK initialization, and the extra instrumentation required to explain a rollout decision.

| Option | Useful starting point | Integration trade-off for this checkout |
| --- | --- | --- |
| Infrai | Backend flag retrieval with public discovery and runnable examples | Fits basic UI toggles refreshed by polling; maintain release records and checkout outcome instrumentation as explicit parts of the application design. |
| LaunchDarkly | Dedicated feature management with SDK-based evaluation | Evaluate it when flag targeting and release workflows dominate the decision; budget for its SDK lifecycle and environment configuration. |
| Unleash | Feature management centered on activation strategies | Evaluate it when strategy configuration and control over deployment matter; server/client configuration and operating ownership still need a decision. |
| Sentry | Application error investigation | Evaluate it when the first useful result is a browser error linked to source code; error instrumentation serves a different purpose from a flag refresh loop. |
| Datadog | Checkout telemetry and monitor configuration | Evaluate it when existing operational telemetry should drive the page; configuring collection and monitor ownership is additional work beyond retrieving flags. |
| Grafana | Dashboards and alert rules around connected data sources | Evaluate it when the checkout signals already live in suitable data sources; connecting those sources and maintaining queries remains part of setup. |

These products address different parts of the incident. A flag specialist can be the better choice for complex targeting or governed release changes. An error specialist can be the better choice for source map analysis and replay-assisted investigation. Keep release audit records and evaluation measurements explicit rather than assuming a flag read produces them. For scheduled checkout reconciliation, use a heartbeat specialist such as Healthchecks to establish whether the job ran at all; an outcome counter cannot explain a job that never emitted an outcome.

The final operational step is to replay representative outcome events through the same counting path before enabling a notification rule. The Go fixture is the smallest check of that path, not a calibrated alert. Run it without a credential to verify deduplication independently of the network. Expand the fixture with staging traffic and another revision before using the aggregate in a real paging decision. Their counts must remain separate.

One failure among three attempts is a reason to inspect this fixture, not evidence for a universal paging threshold. Set a minimum eligible attempt count, a time window, a failure condition, and an owner who can act on the page. Validate those choices against the checkout's normal traffic and error budget. Count attempts that never produce a final outcome through a separate timeout policy; otherwise the denominator can quietly exclude the failures that matter most.

Wrong thresholds have a cost. A tiny beta cohort can cross a percentage threshold after one failed attempt, while a broad environment aggregate can hide a concentrated release failure. Too many false positives consume the attention needed for the next real checkout incident. Preserve the cohort and revision in the evidence, deduplicate first, and page only when the evidence supports an action.

## Further reading

References for evaluating the implementation boundaries:

- [LaunchDarkly SDK documentation](https://launchdarkly.com/docs/sdk)
- [Unleash activation strategies](https://docs.getunleash.io/reference/activation-strategies)
- [Sentry source maps](https://docs.sentry.io/platforms/javascript/sourcemaps/)
- [Datadog monitors](https://docs.datadoghq.com/monitors/)
- [Grafana Alerting](https://grafana.com/docs/grafana/latest/alerting/)
- [Healthchecks documentation](https://healthchecks.io/docs/)
- [RFC 5424: Syslog severity semantics](https://datatracker.ietf.org/doc/html/rfc5424)

If the basic polling boundary fits your checkout, start with the [Infrai documentation](https://docs.infrai.cc/) and inspect discovery before building the backend projection.
