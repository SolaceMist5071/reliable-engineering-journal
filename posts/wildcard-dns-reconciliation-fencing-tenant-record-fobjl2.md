# Wildcard DNS Reconciliation: Fencing Tenant Records and Verification During Zone Migration

Move a zone off a registrar-specific API only when the replacement reconciler can distinguish requested configuration, observed DNS answers, and customer verification evidence. Choose wildcard routing for shared destinations; choose explicit tenant records when individual DNS changes must be independently published and checked. Neither choice makes a successful lookup proof of customer ownership.

TL;DR: Wildcard DNS reduces the number of routing records, but an audit still needs a separate entry for each customer subdomain. Per-tenant records make routing intent more explicit, at the cost of more reconciliation work. During migration, gate progress on fresh observations tied to the current configuration revision, rather than on a successful background job.

## What can wildcard DNS prove about customer verification status?

For a developer tools service onboarding custom domains, two namespaces need different treatment. A tenant under a service-controlled zone can receive a shared routing destination. A customer bringing a name under its own zone needs evidence of control under a defined verification policy. The service controls the first namespace; the customer controls the second. Keep that distinction in the audit model before choosing a record layout.

A wildcard is a DNS answer-generation mechanism. RFC 4592 describes how a wildcard can supply an answer when the queried name does not exist and the closest-encloser rules permit synthesis. It is not a registry of onboarded tenants. An unregistered label can resolve through the same wildcard that serves a registered customer, so resolution alone cannot justify marking that customer verified or enabling its application route.

Existence matters here. An explicit name can change wildcard behavior even when it lacks the record type the application expects. A reconciler that checks only whether the wildcard record exists can therefore miss a tenant-specific routing failure. Query the actual customer name and required type.

Keep verification separate.

RFC 8555 provides a useful concrete boundary: its DNS challenge uses a specific TXT value under an authorization name to demonstrate control for certificate issuance. A matching routing answer is a different observation. Likewise, a certificate authorization is evidence for that protocol and identifier, not a complete application onboarding audit. Define what your own verification state means, what evidence it requires, and when that evidence becomes too old for the operation being authorized.

## Detect drift before changing the publisher

Treat the migration as a reconciliation change with a controlled deployment. The dangerous signal is a growing gap between the latest intent revision and the revision for which published state was last observed. Queue completion cannot close that gap: a worker can finish after publishing an obsolete request, or observe an answer that was valid before a later edit.

Consider an illustrative zone with 3 onboarding entries.

These are example names, not production observations.

| Customer name | Current intent | Evidence needed before advancing |
| --- | --- | --- |
| build.tools.example | Shared destination through wildcard | Actual name resolves as intended; tenant admission is approved separately |
| preview.tools.example | Explicit destination override | Actual name and required type match the override |
| docs.customer.example | Customer-controlled custom name | Routing matches and the required control challenge is satisfied |

This is where the wildcard-versus-record decision becomes operational. With a shared wildcard, one routing change can affect many names, while the tenant ledger still has individual admission and verification states. With explicit records, the controller has more objects to publish and inspect, but it can associate a record change with a specific tenant. Neither layout removes the need to measure drift.

The limitation of wildcard routing is its shared change scope. It is not suitable as the sole source of tenant verification status. Explicit records have a different trade-off: they require publication and observation work for each tenant-specific change. Choose them when independent routing changes justify that operational load.

Don't infer admission.

Track the age of the oldest unreconciled intent, pending work, retries, and observation freshness. Keep detailed customer names in the audit store; aggregate operational metrics by zone and outcome so a new customer does not require a new metric dimension. A completed job count is useful for worker health, but it does not describe the published zone.

## Fence stale jobs before accepting their evidence

Give each desired-state change a monotonically increasing revision within its reconciliation key. Include that revision in queued work and in every observation. A retry for the same revision should converge on the same desired record set; a delayed observation for an older revision must not overwrite the current status. The idempotency boundary belongs in durable state, where competing workers can be checked atomically.

The following Go example isolates the status decision. It deliberately requires two independent evidence fields. The DNS observer and challenge verifier must establish those fields before calling it; this function performs no DNS lookup and publishes no record.

```go
package reconciliation

type Intent struct {
    Revision uint64
}

type Observation struct {
    Revision       uint64
    RoutingMatches bool
    ControlMatches bool
}

type Status string

const (
    Stale           Status = "stale"
    RoutingPending  Status = "routing_pending"
    VerificationDue Status = "verification_pending"
    Ready           Status = "ready"
)

func Evaluate(want Intent, seen Observation) Status {
    if seen.Revision != want.Revision {
        return Stale
    }
    if !seen.RoutingMatches {
        return RoutingPending
    }
    if !seen.ControlMatches {
        return VerificationDue
    }
    return Ready
}
```

For a service-owned subdomain, define the control field through the service's admission policy. For a customer-controlled name, require the challenge evidence that policy specifies. Do not manufacture a challenge result from a routing lookup.

There is a race after this function returns. If another update advances the intent revision before status is persisted, a plain write can still mark an obsolete configuration ready. Commit the result only if the stored intent revision still equals the evaluated revision. When that conditional write fails, enqueue the current revision and leave its status pending. Apply an equivalent ownership check to publishers: fencing status writes alone does not stop a stale worker from changing DNS. For a concrete test, let revision 41 request a shared destination, then let revision 42 introduce an explicit override while the first observation is delayed. Deliver the observation for 41 after the override is accepted. The expected outcome is stale evidence, even if that observation reports a valid DNS answer. Then deliver the job for 42 twice. Both executions should converge on the same override, with neither creating a second logical transition to ready. These revision numbers describe a test sequence, not measured traffic.

Test the ordering.

Bound concurrency per zone or record ownership scope, and give transient failures a retry policy with backoff. Record permanent validation failures for operator action instead of endlessly rescheduling them. These controls trade some throughput for a clearer answer to a postmortem question: which revision was allowed to publish this state?

## Verify the cutover with answers, not acknowledgments

Before switching writers, normalize both representations into comparable record intent. Compare owner name, type, value, TTL, and the ownership scope of each change. Preserve records outside that scope. In particular, do not treat a routing migration as permission to rewrite mail policy: RFC 7489 defines DMARC policy discovery through TXT records under the relevant policy name. An unrelated TXT record is not migration debris.

Test the observer against the failure modes that change the decision: an unknown label answered by a wildcard, an explicit name that prevents the expected wildcard synthesis, a customer challenge that is missing, and an observation from an older revision. Also exercise a duplicate delivery and a worker that resumes after losing its publishing authority. The expected result should be continued convergence without granting readiness from stale evidence.

Inspect the destination authoritative servers before changing delegation, then inspect both delegation and application-facing resolution after the change. An API acknowledgment establishes that a request was accepted under that API's contract. It does not establish what every resolver currently returns. RFC 1034 describes DNS caching and TTL behavior; RFC 2308 specifies negative caching, which matters when a customer name was queried before its record existed. Repeatedly rewriting a correct record does not invalidate those cached answers.

Budget operational capacity for observation as well as publication. Explicit tenant records increase the number of changes and checks as tenant count grows. A wildcard can reduce routing objects, but customer evidence, application admission, and exception handling still require work. Choose the layout whose failures the on-call team can identify and repair within its operational constraints. Unit price is not the deciding signal.

## Roll back the writer without losing the audit trail

Keep a reviewed snapshot of the prior desired state and the mapping into the replacement publisher. Before enabling the new writer, disable or fence the old one and record that handoff. A rollback must perform the same handoff in reverse; two active controllers can each report success while repeatedly undoing the other's intent.

If published observations diverge from the accepted revision, pause further changes in the affected ownership scope, inspect authoritative answers, and reconcile against the chosen snapshot. Preserve failed attempts and observations. Reverting configuration does not make earlier verification evidence current, and cached answers can outlive the writer switch.

Resume only after current routing observations and the required customer evidence satisfy the same readiness policy used before migration. The useful audit outcome is a trace from intent revision to publication attempt to observed answer to verification decision. Wildcards and explicit records can both support that trace. Choose based on the routing isolation you need, then make the scheduler prove convergence.

## References

- RFC 4592, The Role of Wildcards in the Domain Name System: https://datatracker.ietf.org/doc/html/rfc4592
- RFC 1034, Domain Names—Concepts and Facilities: https://datatracker.ietf.org/doc/html/rfc1034
- RFC 2308, Negative Caching of DNS Queries: https://datatracker.ietf.org/doc/html/rfc2308
- RFC 8555, Automatic Certificate Management Environment: https://datatracker.ietf.org/doc/html/rfc8555
- RFC 7489, Domain-based Message Authentication, Reporting, and Conformance: https://datatracker.ietf.org/doc/html/rfc7489
