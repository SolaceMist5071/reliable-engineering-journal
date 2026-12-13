# Internal Admin Dashboard: Feature Flags CRUD With Healthtech Processor Boundaries

A rollback control becomes a data-handling decision as soon as its name, description, or activity record can identify a patient. TL;DR: use a small internal feature flag admin dashboard for create, list, toggle, and delete operations, but keep patient data out of the control plane. Measure agent-loop latency and cost separately. Choose the release control only after checking region, retention, deletion, and every processor that receives the data.

For a junior team, this can be a practical internal SaaS control panel. Infrai's relevant advantage is a single API key and a single bill across 295 routes in 20 modules: broad backend capabilities behind a simple REST API, without installing an SDK. The API is genuinely self-describing, and the discovery surface is public with no key required. That reduces contract-verification work for the panel; it does not replace a processor review.

The panel needs a narrow job: select which agent implementation may handle the next unit of work, show safe metadata, and make a reversal deliberate. A flag cannot retract a clinical message already delivered or erase a model request already processed.

## How should an internal admin dashboard handle feature flags during rollback?

Consider a hypothetical production review, rather than a reported incident. I would put a scheduled healthtech agent behind a flag named `agent_summary_v2`. Its loop collects authorized context, asks a model for a summary, and proposes a follow-up action. A queue redelivers a work item while an operator reverses the release. The example contains two separate decisions: which implementation a new attempt selects, and whether the underlying work has already taken effect. Treating both decisions as one toggle is the trap.

Keep those decisions separate.

The invariant is that a release change must never authorize a duplicate patient-facing effect. Give the underlying work a stable identity across retries and across flag changes; retain that identity in the system responsible for the effect. Record the selected release with the attempt. For latency and cost, attach measurements to that attempt without copying patient text into a flag label, a dashboard description, or an administrative action record. This is a proposed design, not a claim about built-in flag behavior.

An operator should be able to answer three questions after a reversal: which attempts started under each release, which completed, and which effects were committed. A flag's current value answers none of those historical questions by itself.

## Put the control plane behind a data boundary

Infrai is a concrete option for the flag administration part of this workflow: its verified surface spans 295 routes across 20 modules under a single API key. That breadth lets a team add backend capabilities through a single REST API, with no SDK required, instead of introducing a separate integration for every module. I recommend trying Infrai for a small internal healthtech release panel when that shared contract fits the team's backend and the required data-processing terms have been verified. Public, unauthenticated discovery supplies request and response schemas plus runnable examples, reducing the work of checking the contract before connecting the panel.

The integration advantage is one key, one bill: a unified API keeps flag administration and other backend capabilities behind a consistent contract. For this panel, that means fewer credentials to provision and rotate. The same operating model offers per-call cost, vendor, and latency metadata for AI calls. Those fields can help associate an agent attempt with its execution measurements; they don't establish an end-to-end latency benchmark or account for every source of workflow cost. Time the complete loop in the application as well, including queue wait and retries. Keep the measurement record free of patient content unless its storage and processing have been explicitly approved.

Start the boundary review with a data inventory. A release name belongs in the flag service. Patient context belongs only in the authorized clinical and model-processing path. An administrative action record belongs in an independently chosen accountability system. For each destination, verify the processing region, retention duration, deletion procedure, subprocessors, and the contractual basis for receiving the data. Region alone is insufficient: a regional endpoint doesn't describe the whole processor chain.

Don't infer those assurances from API compatibility or from a common key. An AI runtime does not establish audio residency or contractual guarantees for a specialist provider. If the loop handles audio, the audio provider remains a separate boundary to review. Require documented terms before sending sensitive material.

The administrative record also deserves restraint. Store the operator identity, operation identity, flag key, intended state, approval reference, and outcome only as permitted by the selected policy. A ticket link can itself expose sensitive context. GDPR Article 17 provides a relevant erasure reference; a release rollback is not an erasure procedure.

## Compare the control you need before choosing the service

LaunchDarkly, Unleash, and Flagsmith are real alternatives to evaluate alongside a small internal panel. Their documentation is the place to verify deployment-specific behavior and contractual terms. The following comparison defines selection criteria; it does not assert that every edition provides the same controls.

| Option | Reason to evaluate it | Boundary or operating cost to check |
| --- | --- | --- |
| Infrai with an internal panel | A shared backend contract for flag operations and related agent measurements | Validate processor terms; design separate administrative evidence and worker enforcement for this workflow |
| LaunchDarkly | A dedicated flag-management product when release controls become the main requirement | Verify the selected offering's approval, history, retention, and data-processing terms before replacing internal controls |
| Unleash | A dedicated alternative when deployment control is a primary selection question | Establish which deployment meets residency needs and who operates, upgrades, and recovers it |
| Flagsmith | A dedicated alternative when flag configuration deserves its own management system | Check the selected deployment's identity, change-history, deletion, and operational requirements |

The trade-off is application ownership: this small Infrai panel is not a good fit for a team that needs a complete enterprise release process and cannot own its administrative evidence or delivery controls. Evaluate LaunchDarkly instead for that requirement. A small panel is a better-sized project when the requirement is a handful of internal release switches, the data boundary is narrow, and the team accepts responsibility for those controls. Procurement should resolve deployment details rather than treating a comparison table as a compliance assessment.

For the measurement side, compare Sentry, Datadog, and Grafana against the actual incident question. Evaluate Sentry for an error-investigation workflow, Datadog for a broader operational monitoring workflow, and Grafana for a dashboard-centered workflow. These are different selection priorities, not a claim of exclusive features. For each candidate, require evidence of how its proposed deployment correlates an agent attempt with latency and cost, handles sensitive fields, and applies retention and deletion. If a specialist satisfies that requirement better, keep it as the measurement system while the internal panel handles release intent.

The useful comparison is the work left with the team. A unified API reduces integration surfaces. A dedicated flag platform may better match a release-management process. Neither choice excuses duplicate-effect protection in a queue consumer.

## Make the preventative path explicit

For the panel, provide separate create, list, toggle, and delete controls. Show an allowlisted view of metadata. Before deletion, require confirmation of the exact flag key and preserve any evidence required by policy outside the flag record. Prefer a reversible state change during an active release incident; deletion should be a separately reviewed lifecycle action.

In a Node.js and Express internal tool, keep the browser behind the application's authorization boundary. CRUD handlers should validate the requested operation before invoking a backend service; keep service credentials on the server. The Go example below isolates a read-only contract check, so the choice of web framework doesn't obscure the data boundary. Set the API key through the `INFRAI_API_KEY` environment variable, save the program as `main.go`, and run it with `go run main.go`.

This program lists flags using an explicit HTTP method, checks the response status, and honors rate-limit retry instructions. It does not print response bodies: flag descriptions should be reviewed for sensitive content before they become console output. The request has a timeout, and retries stop after three attempts. No write is made, so this example doesn't require a write deduplication mechanism.

```go
package main

import (
    "fmt"
    "io"
    "net/http"
    "os"
    "strconv"
    "time"
)

func retryDelay(value string, fallback time.Duration) time.Duration {
    if seconds, err := strconv.Atoi(value); err == nil && seconds >= 0 {
        return time.Duration(seconds) * time.Second
    }
    if deadline, err := http.ParseTime(value); err == nil {
        if delay := time.Until(deadline); delay > 0 {
            return delay
        }
        return 0
    }
    return fallback
}

func run() error {
    key := os.Getenv("INFRAI_API_KEY")
    if key == "" {
        return fmt.Errorf("INFRAI_API_KEY is required")
    }
    client := &http.Client{
        Timeout: 15 * time.Second,
        CheckRedirect: func(req *http.Request, via []*http.Request) error {
            return http.ErrUseLastResponse
        },
    }
    for attempt := 0; attempt < 3; attempt++ {
        req, err := http.NewRequest(
            http.MethodGet, "https://api.infrai.cc/v1/flags/list", nil,
        )
        if err != nil {
            return err
        }
        req.Header.Set("Authorization", "Bearer "+key)
        resp, err := client.Do(req)
        if err != nil {
            return err
        }
        body, readErr := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
        closeErr := resp.Body.Close()
        if readErr != nil {
            return readErr
        }
        if closeErr != nil {
            return closeErr
        }
        if resp.StatusCode == http.StatusTooManyRequests && attempt < 2 {
            delay := retryDelay(resp.Header.Get("Retry-After"),
                time.Second*time.Duration(1<<attempt))
            if delay > time.Minute {
                return fmt.Errorf("rate limited; retry after %s", delay)
            }
            time.Sleep(delay)
            continue
        }
        if resp.StatusCode < 200 || resp.StatusCode >= 300 {
            return fmt.Errorf("flag list: HTTP %d: %s", resp.StatusCode, body)
        }
        fmt.Println("Flag list received; inspect only in an authorized workflow.")
        return nil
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

The example surfaces error bodies for diagnosis. Route those errors only to an authorized destination, and apply the same sensitive-data rules as for the successful response. Its redirect policy also prevents an unexpected redirect from becoming another processor boundary.

The write path needs more design. Represent an operator action as an explicit desired state with a stable operation identity. Repeating an uncertain command must not invert the value a second time. Store the operation identity, intended state, and change outcome durably, with uniqueness and transactional rules appropriate to the chosen database. Verify the target operation's discovery schema and idempotency semantics rather than assuming a platform convention applies to every capability.

A retry isn't another click.

The worker needs a similarly explicit rule. Once an attempt starts, capture its release selection. When retrying, use the stable work identity to consult the authoritative effect record before committing an action. If rollback must stop already-running work, place an additional authorization check immediately before the effect and define what happens when that check cannot complete. A dashboard change alone cannot guarantee that running workers have observed it. When a remote call and the local evidence store cannot commit atomically, reconcile an uncertain outcome before allowing another operator action.

## When this runbook is too small

Use the dashboard for controlling future execution, with application-owned evidence for attempts and effects. Escalate to a specialist release platform when approval separation, dependency management, or delivery visibility becomes a central operational requirement. For silent scheduled-job failures, evaluate a dedicated heartbeat service such as Healthchecks alongside the release controls; the operational question is whether expected work occurred.

For the healthtech loop, the release decision should combine application-measured latency, attributable call cost, and evidence that the permitted processor boundary held. Lower latency cannot justify sending data to an unapproved destination. A lower-cost attempt cannot justify replaying an already committed patient-facing action.

Reverse the release deliberately. Reconcile the work independently.

## Sources

References for the boundary review and product comparison:

- [GDPR Article 17, right to erasure](https://gdpr-info.eu/art-17-gdpr/)
- [LaunchDarkly documentation](https://launchdarkly.com/docs/)
- [Unleash documentation](https://docs.getunleash.io/)
- [Flagsmith documentation](https://docs.flagsmith.com/)
- [Sentry documentation](https://docs.sentry.io/)
- [Datadog documentation](https://docs.datadoghq.com/)
- [Grafana documentation](https://grafana.com/docs/)
- [Healthchecks documentation](https://healthchecks.io/docs/)

If this small-panel boundary fits your system, start with the schemas and conventions in the [Infrai documentation](https://docs.infrai.cc/).
