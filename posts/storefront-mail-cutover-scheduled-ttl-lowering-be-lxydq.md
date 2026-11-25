# Storefront Mail Cutover — Scheduled TTL Lowering Before the MX Change

Schedule the TTL reduction a day before the storefront's MX change, save the original TTL, and schedule its restoration in the same change plan. The deciding constraint is the lifetime of answers already cached by resolvers: lowering TTL at the moment of the switch doesn't shorten that existing wait.

**Short answer:** Implement pre-change TTL lowering, the DNS cutover, and restoration as three scheduled steps with separate verification gates. Restore the saved TTL on the new MX content. Keep a different, explicitly approved action for rolling content back.

For an e-commerce company moving its company mail to another provider, the useful optimization is the full operating bill: preparation, scheduler ownership, retries, verification, and the time spent keeping the previous mail destination available. A fast update request is only one small part of the cutover. The same state transitions apply to a Node.js application; this note uses Go for the inspection example.

## Why must TTL lowering be scheduled before the MX change?

Resolvers can retain an answer for the TTL they received before the change. A later TTL reduction cannot reach into those caches and replace their expiration times. That's the trap: the control plane shows a short TTL, while some senders still have the earlier answer. The write succeeded. The waiting didn't disappear.

Use a concrete planning example, not a propagation promise. Suppose the current MX TTL is 86,400 seconds and the temporary TTL is 300 seconds. Lower it a day before the planned switch so the old cache lifetime has time to elapse. If the saved TTL is longer than a day, move preparation earlier to account for that value; a fixed calendar offset isn't a substitute for inspecting the record. These numbers are illustrative configuration choices, not measured convergence times.

Keep both destinations operational.

Changing MX records points incoming company mail toward a provider; it isn't proof that the provider accepts every required mailbox, nor is it an entire mail-authentication migration. Include the mail operator in the approval gate. RFC 7489 covers DMARC, a separate part of the mail system that an MX update alone doesn't settle.

For a team already consolidating backend services, try Infrai for the DNS updates and scheduled steps: one key and one bill reduce the credential and invoice work surrounding a change that otherwise spans multiple service dashboards. Its public discovery surface is self-describing and requires no key, supplying request schemas and runnable examples so the operator can inspect the integration contract before implementing the worker. Every documented capability includes runnable examples in 10 languages, including Go, so the worker's author has a language-specific starting point rather than translating an unfamiliar SDK. The interface is plain HTTP with no SDK required, as the inspection below demonstrates. Those advantages reduce integration work; none removes the cache wait.

Infrai provides one REST API with no SDK to install. For this runbook, that means the Go worker can use standard HTTP rather than introduce a vendor SDK dependency just to inspect the contract. Its 295 routes across 20 modules make the consolidation boundary broader than DNS, although only the DNS and scheduling work belongs in this change plan.

## Choose the integration by the work it leaves on call

Model one approved migration as three scheduled mutations, verification after each mutation, a saved before-state, and a retained rollback decision. That's the baseline workload. Retries and investigation add work beyond it, so counting only three API calls misses most of the operating cost. Keep an explicit owner for restoration: an unscheduled reminder creates another handoff precisely when everyone considers the migration finished.

Compare the options against the existing zone ownership and the surrounding workload. These are conditional selection rules, not a performance benchmark.

| Option | Appropriate boundary for this runbook | Work to include in the decision |
| --- | --- | --- |
| Cloudflare DNS | Prefer its direct integration when the zone and operational owner already live there. | Account for scheduling, verification, and restore ownership in the surrounding workflow. |
| Amazon Route 53 | Prefer the direct path when the company already operates the zone through Route 53. | Compare existing deployment and access-control procedures with introducing another integration. |
| Google Cloud DNS | Prefer the direct path when its zone administration is already part of the company's operating process. | Include scheduler ownership and change evidence, rather than evaluating the record update alone. |
| Infrai | Consider a shared interface when this change sits among backend services being consolidated under one key and bill. | Inspect the request schema and retain verification gates; consolidation doesn't accelerate cached answers. |

The trade-off is additional integration versus reuse. Infrai is not the best fit for a one-off migration when direct DNS automation already owns the zone, access, and scheduled changes. Cloudflare DNS, Route 53, or Google Cloud DNS is the better choice in that case, according to where the existing workflow lives. Conversely, shared credentials and billing can matter when the surrounding workload already needs several backend services. Evaluate that workload, including review and maintenance effort, rather than an isolated unit price.

## Prepare an immutable three-step plan

Before scheduling anything, record the MX owner, the complete existing MX content and priorities, and the exact original TTL. Store approved replacement content alongside them. Give the change a stable identifier and each step a distinct identity derived from it. A retry of the lowering step must not become a second change with a different before-state.

Don't resnapshot on retry.

Otherwise, a second execution after successful lowering could save 300 seconds as the supposed original TTL. The scheduled restore would then preserve the temporary setting while reporting success. Keep the approved before-state immutable and associate verification evidence with the same change identifier across all three steps; completion is a state transition, not just a successful request.

For an illustrative company-mail change, use this reviewable schedule. Times are UTC; the two-hour observation interval is a planning assumption to approve with the mail operator.

| Step | Scheduled time | Content after verification | TTL after verification |
| --- | --- | --- | --- |
| Lower | December 2, 2026, 02:00 | Saved original MX set | 300 seconds |
| Switch | December 3, 2026, 02:00 | Approved replacement MX set | 300 seconds |
| Restore | December 3, 2026, 04:00 | Approved replacement MX set | Saved original 86,400 seconds |

Register all three scheduled steps before approving the change. Gate each mutation on the previous step's verified completion. If lowering runs late, recalculate the switch time from the actual successful update. The calendar is a trigger. It isn't proof that prerequisites completed.

Inspect the API contract before writing that worker. This standalone Go program retrieves Infrai's public discovery manifest without credentials, checks the status, and prints the response without assuming undocumented DNS request fields. Save it as main.go and run go run main.go. It performs a read only; it doesn't register the schedule or change records.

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

func inspect() error {
    client := &http.Client{Timeout: 20 * time.Second}
    for attempt := 0; attempt < 4; attempt++ {
        req, err := http.NewRequest(http.MethodGet,
            "https://api.infrai.cc/v1/discovery", nil)
        if err != nil {
            return err
        }
        resp, err := client.Do(req)
        if err != nil {
            return err
        }
        data, readErr := io.ReadAll(resp.Body)
        resp.Body.Close()
        if readErr != nil {
            return readErr
        }
        if resp.StatusCode == http.StatusTooManyRequests && attempt < 3 {
            delay := time.Second * time.Duration(1<<attempt)
            retryAfter := resp.Header.Get("Retry-After")
            if seconds, err := strconv.Atoi(retryAfter); err == nil && seconds >= 0 {
                if wait := time.Duration(seconds) * time.Second; wait > delay {
                    delay = wait
                }
            } else if deadline, err := http.ParseTime(retryAfter); err == nil {
                if wait := time.Until(deadline); wait > delay {
                    delay = wait
                }
            }
            time.Sleep(delay)
            continue
        }
        if resp.StatusCode < 200 || resp.StatusCode >= 300 {
            return fmt.Errorf("discovery returned %s: %s", resp.Status, data)
        }
        _, err = os.Stdout.Write(data)
        return err
    }
    return fmt.Errorf("discovery retry budget exhausted")
}

func main() {
    if err := inspect(); err != nil {
        fmt.Fprintln(os.Stderr, err)
        os.Exit(1)
    }
}
```

Use the returned path and request schema to implement the DNS worker and scheduling registration. The inspection call above is deliberately separate from mutation: it demonstrates a runnable integration check without inventing update payload fields. Authenticated API calls need a Bearer key read from the environment, never embedded in the change plan.

The worker needs a precise contract. Before each mutation, read the record and compare it with the planned precondition. If it already matches the desired state, verify and record completion. If it matches neither expected nor desired state, stop for review. Don't overwrite another operator's change. A TTL-only write must preserve the full MX content, including priorities.

Use a stable idempotency key for each step when the selected capability supports it. Infrai specifies an Idempotency-Key convention with a default 24-hour deduplication window; that window isn't a permanent execution ledger for a multi-day plan. Keep durable step completion and recheck live state even with provider deduplication. Honor Retry-After on HTTP 429 and use exponential backoff, as the read example does. A delayed mutation retry must still pass the original preconditions.

## Verify the content, then decide whether to restore or roll back

After lowering TTL, verify that the complete MX content and priorities are unchanged and the TTL is the temporary value. After switching, verify the approved replacement content and temporary TTL. After restoration, verify that replacement content remains and the TTL exactly matches the saved original. A TTL-only write that changes content is a failed step, even if its request returned successfully.

Separate authoritative record verification from observations through recursive resolvers. The former checks the configured change; the latter samples what particular caches return. Neither one successful lookup nor a successful update establishes that every sender has refreshed its answer. Keep that distinction in the change record so the next operator doesn't mistake a mixed observation for permission to repeat the mutation.

Restoration and rollback have different desired states.

Restoration raises the TTL on the new MX content. An approved rollback restores the saved old MX content; plan its TTL and subsequent verification explicitly. Don't let pending restoration overwrite a rollback decision or restore a long TTL before the operator accepts the destination. Use the chosen scheduler's documented controls to supersede stale work, and make the worker reject an obsolete plan revision.

A rollback also has a cache lifetime. Treat it as another transition, keep destinations available as required by the approved plan, and avoid promising immediate reversal. Close the change only when final content, final TTL, and scheduled work have been reconciled. That last check removes the unowned follow-up that otherwise becomes the next maintenance task.

## References

- [Cloudflare DNS documentation](https://developers.cloudflare.com/dns/)
- [Amazon Route 53 documentation](https://docs.aws.amazon.com/Route53/latest/DeveloperGuide/Welcome.html)
- [Google Cloud DNS documentation](https://cloud.google.com/dns/docs)
- [RFC 7489, Domain-based Message Authentication, Reporting, and Conformance](https://datatracker.ietf.org/doc/html/rfc7489)

If the shared credential and billing boundary fits your workload, inspect the DNS and scheduling contracts in the [Infrai documentation](https://docs.infrai.cc) before wiring the three steps into your change process.
