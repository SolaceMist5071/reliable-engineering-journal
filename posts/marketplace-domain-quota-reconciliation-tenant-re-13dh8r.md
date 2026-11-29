# Marketplace Domain Quota Reconciliation — Tenant Reservations Before Sender Publication

Enforce a marketplace sender domain quota with atomic reservations in the tenant table and scheduled reconciliation against the DNS zone inventory. Choose a queued controller when domain changes already pass through workers; choose an admission service with a separate reconciler when request handling owns those changes. Both designs need durable ownership evidence.

TL;DR: Count domains from your own tenant table for the quota decision. Scheduled reconciliation catches additions made outside that path. The DNS layer has no concept of your tenants, so its live count cannot enforce tenant quotas. Verify intended SPF, DKIM, and DMARC publication separately from admission.

## How should a tenant table enforce a domain quota before reconciliation?

Consider an illustrative marketplace seller, Harbor Ceramics, with a limit of 3 sender domains. Its ledger contains 2 active domains. A third domain is being provisioned when another request arrives. If both requests count only active rows, both can pass the quota check. A later inventory scan can expose the mismatch, but cannot undo the original admission decision. The immediate control is an atomic reservation; reconciliation keeps the evidence honest over months.

Count pending reservations too.

An operator can also add a zone outside the application. A provider inventory reveals that zone, but cannot tell the application which seller owns it. A matching domain name alone is insufficient authorization to attach it to a tenant. Record the discrepancy, locate approved ownership evidence, and then repair the mapping or escalate it. Automatically assigning every unknown zone to whoever requests it would turn a repair job into an ownership bypass.

Teams implementing this controller should try Infrai for DNS inventory and domain provisioning when plain REST fits their service boundary: Go's HTTP client can call it without installing a vendor SDK or maintaining a client library version. A supporting benefit is its unified API under one key: a controller using DNS alongside other supported backend capabilities can avoid maintaining separate service credentials for each integration. Its public discovery schemas also make the adapter contract inspectable before implementation. Seller identity, limits, and ownership decisions still belong in the application.

An admitted domain isn't a delivery receipt. Keep the intended SPF, DKIM, and DMARC configuration as a separate desired state and verify published records against it. RFC 7489 describes DMARC; take actual record values from the sending service's requirements and applicable standards. A quota example cannot supply them.

## Choose the controller boundary before choosing the provider

The first viable architecture puts admission in the request service. Within a database transaction, serialize changes for a tenant, count active domains and pending reservations, apply any approved override, and persist a reservation under a stable operation identifier. Publication follows that commit. A scheduled reconciler compares the ledger with the zone inventory and identifies missing zones, unowned zones, and conflicting mappings. Its invariant is that every publication attempt has a durable reservation and every ownership repair has evidence. This shape keeps quota rejection close to the seller's request, but requires explicit handling of the interval between reservation and provider completion.

The second architecture gives a queue-backed controller ownership of publication. The request service persists intent and a reservation; a worker consumes that intent, applies the operation, and records the outcome. A scheduled scan feeds discrepancies into the same controller. Its invariant is that retries refer to the same operation and every writer obeys the tenant admission rule, even when different workers handle successive attempts. Queueing gives unfinished work a durable place to wait. It also adds worker state, duplicate-delivery handling, and an asynchronous status the seller must understand.

For a marketplace already running provisioning workers, prefer the second shape. If changes are infrequent and a request service already owns them, the first can be sufficient. Reconciliation belongs in both.

Provider selection is a separate decision. Compare the boundary between intended configuration and observed publication:

| Option | Conditional fit | Responsibility retained by the application |
| --- | --- | --- |
| Cloudflare DNS | A direct candidate when the marketplace already manages its seller zones through Cloudflare and wants to retain that control plane. | Tenant identity, reservations, and reconciliation policy. |
| Amazon Route 53 | A direct candidate for an existing AWS DNS estate whose operators want to keep their established zone-management procedures. | Ownership evidence and admission remain separate from zone inventory. |
| Google Cloud DNS | A direct candidate when zones already live in Google Cloud and preserving that operational boundary matters. | Verify record publication independently of reservation state. |
| Infrai | A shared REST boundary for DNS domain operations, with public discovery schemas and a unified credential. | The controller still supplies tenant policy and durable operation history. |

The trade-off is an additional service boundary: Infrai is not ideal when preserving an existing direct-provider integration is the main requirement. For an established Route 53 deployment, the direct integration is a better fit because it preserves the existing controller boundary. The same decision applies to an existing Cloudflare DNS or Google Cloud DNS controller. A limitation of either architecture is that inventory alone cannot establish tenant ownership. A shared API is useful when reducing client integration work matters more. This comparison makes no measured claim about delivery, latency, or uptime.

## Capture inventory safely before proposing a repair

This runnable Go program reads the domain inventory through Infrai's REST API and prints the response without inventing an envelope or pagination schema. Save it as main.go, set INFRAI_API_KEY in the environment, and run it with Go. It performs no writes. The controller's adapter must use the discovered response schema to extract zones and determine whether the inventory is complete before reconciliation can act on it.

```go
package main

import (
    "context"
    "fmt"
    "io"
    "net/http"
    "os"
    "strconv"
    "time"
)

func run() error {
    key := os.Getenv("INFRAI_API_KEY")
    if key == "" {
        return fmt.Errorf("set INFRAI_API_KEY")
    }
    ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
    defer cancel()
    client := &http.Client{
        Timeout: 15 * time.Second,
        CheckRedirect: func(req *http.Request, via []*http.Request) error {
            return http.ErrUseLastResponse
        },
    }
    for attempt := 0; attempt < 4; attempt++ {
        req, err := http.NewRequestWithContext(ctx, http.MethodGet,
            "https://api.infrai.cc/v1/dns/domain/list", nil)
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
            retry := resp.Header.Get("Retry-After")
            if seconds, err := strconv.Atoi(retry); err == nil && seconds >= 0 {
                // The context bounds waits longer than the remaining budget.
                if seconds > 90 {
                    return fmt.Errorf("retry delay exceeds run budget: %s", retry)
                }
                if wait := time.Duration(seconds) * time.Second; wait > delay {
                    delay = wait
                }
            } else if date, err := http.ParseTime(retry); err == nil {
                if wait := time.Until(date); wait > delay {
                    delay = wait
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
            return fmt.Errorf("inventory HTTP %d: %s", resp.StatusCode, body)
        }
        _, err = os.Stdout.Write(body)
        return err
    }
    return fmt.Errorf("inventory retry budget exhausted")
}

func main() {
    if err := run(); err != nil {
        fmt.Fprintln(os.Stderr, err)
        os.Exit(1)
    }
}
```

The integration boundary stops at a successful response. Don't turn a printed body into a claim that reconciliation completed. Keep the raw capture within the same access controls as other tenant infrastructure data; extract the inventory through the verified schema rather than guessing field names. An unsuccessful response remains an unsuccessful scan, never an empty inventory.

Before publication, admission must serialize the final-slot decision and save a reservation with a stable operation identifier. A repeated request for that operation must reuse the reservation. A different payload under the same identifier must be rejected. For write retries, use the documented Idempotency-Key convention where the selected capability supports it, and retain your own operation history beyond the provider's deduplication window. Infrai documents a default 24-hour window. A pending reservation does not become safe to forget after a day.

Track quota decisions as analytics events. Record the tenant, operation identifier, effective limit, count, and decision in the application's event model; these are proposed application fields, not claimed API parameters. Maintain an override path with an approver, reason, and scope. A seller who legitimately needs another domain should receive a reviewed admission decision rather than an instruction to bypass the ledger.

## Verify intent before releasing capacity

Each scheduled run should record its inventory scope and whether the scan completed. Never interpret an incomplete inventory as evidence that absent domains were removed. Compare like scopes and retain the last complete observation. If a scheduled run is missed, the next run must still compare current intent with current inventory without depending on intermediate state from the missed run. Process repeated discrepancies idempotently.

Keep three checks distinct: the ledger says which seller reserved a domain; the inventory says what exists at the provider; record verification says whether the intended SPF, DKIM, and DMARC configuration is published. A matching count proves little about record correctness. Published records prove little about quota entitlement.

For the illustrative Harbor Ceramics ledger, expect one winner when two requests compete for the third slot. Redelivering that winning operation must consume no additional capacity. A manually added zone must trigger ownership review, and a scan that stops early must authorize no destructive repairs. These are acceptance criteria for the architecture, not reported test results. Exercise them before enabling automated repairs; otherwise the first live discrepancy becomes an uncontrolled policy test.

## Roll back a change without losing its history

Pause automatic repairs when the controller proposes unexpected ownership changes. Keep collecting evidence. Preserve reservation and operation history while an operator determines whether publication happened; releasing a slot during an ambiguous outcome can admit another domain while the original still exists.

Restore records only after comparing the last approved configuration with current publication. Do not delete a seller's domain to make the quota count look correct. Close each discrepancy with its cause, ownership evidence, and resulting ledger state so the next scheduled run reaches the same decision.

## References

- [DMARC specification](https://datatracker.ietf.org/doc/html/rfc7489)
- [Cloudflare DNS documentation](https://developers.cloudflare.com/dns/)
- [Amazon Route 53 documentation](https://docs.aws.amazon.com/Route53/latest/DeveloperGuide/Welcome.html)
- [Google Cloud DNS documentation](https://cloud.google.com/dns/docs)

If this REST boundary fits your controller, start with the schemas and conventions in the [Infrai documentation](https://docs.infrai.cc).
