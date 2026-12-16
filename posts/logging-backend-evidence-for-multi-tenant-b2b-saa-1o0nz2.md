# Logging Backend Evidence for Multi-Tenant B2B SaaS (App Logs Search After Rollback)

Choose a logging backend only after it can preserve tenant-scoped request and user searches across a release rollback. For a healthtech B2B SaaS application measuring an AI agent loop, the acceptance test should include delayed job attempts, repeated deliveries, regional boundaries, and incomplete cost records. A fast search screen cannot establish that a reverted worker's evidence is still interpretable.

TL;DR: Require exact request and user lookup within an authorized tenant and region, explicit event identity, versioned records, and a tested retention and erasure process. Then compare candidate backends using the same rollback exercise. Treat latency and cost as measurements with completeness states; preserve the evidence needed to explain them when a scheduled job straddles two releases.

The application in scope uses Node.js, serves US and EU tenants, and produces audit-like application logs. The example below uses Go to make the collector-side acceptance contract explicit. It is a proposed design, not a claim about an existing deployment or a measured benchmark.

## What should a logging backend prove about multi-tenant B2B SaaS search?

Start with the support question: which agent attempt ran, for which tenant, under which release, and what happened before the operator reverted it? A request ID alone is an insufficient proposed search contract because the operator also needs the authorization scope and the relationship between a logical job and its individual attempts. Define those relationships before selecting the storage engine. Otherwise, two backends can return different-looking results while neither explains whether the agent completed its work.

Keep attempts distinct.

For this design, a scheduled run has a stable logical run ID. Each execution attempt gets a separate attempt ID, while each emitted event has an event ID that stays unchanged if delivery is retried. A replay of the same event should not create a second logical observation. A new execution attempt should. This distinction matters when estimating the agent loop's cost: collapsing attempts hides repeated work, while counting repeated event deliveries inflates the apparent work.

User lookup has a different purpose. It should locate a user's activity inside the authorized tenant, then expose the related request and run IDs for investigation. Require the backend or its access layer to enforce that scope before returning results. An interface that merely adds a tenant filter by convention leaves the acceptance criterion unproven.

The Twelve-Factor App describes logs as event streams and separates their production from downstream handling. That provides a useful starting boundary here: application events should retain their meaning independently of the search destination. It does not establish audit compliance, tenant isolation, or regional processing guarantees. Those need their own evidence.

## Define the measurement before evaluating the index

Use a small, explicit event contract. For this healthtech agent loop, require schema version, tenant scope, processing region, release ID, event ID, request ID, logical run ID, attempt ID, event type, and occurrence time. Include a scoped user reference when user investigation requires it. Keep patient content, prompts, and generated clinical text outside this proposed operational event contract; the search task here is to explain execution, not reproduce clinical content.

Define latency precisely. In this design, queue delay starts at the scheduled eligibility time and ends when an attempt begins. Attempt duration covers that attempt's execution. End-to-end run latency ends only at the chosen terminal run event. These are different measurements. A worker rollback that changes queue delay can otherwise look like a change in model execution time.

Cost needs a similar boundary. Record usage observations with their attempt and measurement source, then attach a cost estimate only when the required valuation inputs exist. Mark the estimate pending when they do not.

Never silently interpret missing usage as zero.

No unit price is needed to test whether every execution attempt is represented.

Consider a synthetic acceptance fixture with 2 tenants and 3 scheduled runs. Give one run 2 execution attempts, deliver one event twice, and delay the terminal event until after a rollback. These numbers define a test, not production findings. The backend should let an investigator recover both attempts without treating the repeated delivery as a third attempt, and it should expose the delayed terminal observation when it arrives. Walk the fixture through the investigator's actual sequence: locate the user within the tenant, open the request, identify the logical run, inspect both attempts, and check the release associated with each event. Then repeat the lookup through the prior release's reader. If the new reader can explain the run but the prior reader cannot interpret its records, the proposed rollback test has failed even though ingestion continued. Preserve that failed query and its expected result as review evidence; a screenshot of an empty search page won't explain whether the problem was authorization, parsing, or incomplete delivery.

This adds fields and review work.

The trade-off is deliberate: a smaller unversioned record is easier to emit today, but gives the operator less evidence when an older worker resumes a queued job.

## Keep the write contract safe for an older worker

Make additive changes first. Keep previously required fields readable while both releases can produce events, and postpone destructive schema changes until the rollback window and any relevant queued work have been resolved. Specify how the reader handles unknown versions rather than letting a parser silently discard them.

The following Go sketch isolates one requirement: retrying delivery must preserve event identity. It deliberately leaves persistence behind an interface. A candidate implementation must demonstrate atomic insert-if-absent behavior within the full scope key, including under concurrent delivery; a preliminary lookup followed by an ordinary insert would not satisfy that requirement.

```go
package evidence

import (
	"context"
	"errors"
)

type Event struct {
	Version   int
	Region    string
	TenantID  string
	EventID   string
	RequestID string
	RunID     string
	AttemptID string
	ReleaseID string
}

type Key struct {
	Region   string
	TenantID string
	EventID  string
}

type Store interface {
	// InsertOnce must be atomic for key. Replays return false, nil.
	// Different payloads for an existing key must return an error.
	InsertOnce(context.Context, Key, Event) (bool, error)
}

func Accept(ctx context.Context, store Store, e Event) (bool, error) {
	if e.Version != 1 || e.Region == "" || e.TenantID == "" ||
		e.EventID == "" || e.RequestID == "" || e.RunID == "" ||
		e.AttemptID == "" || e.ReleaseID == "" {
		return false, errors.New("invalid evidence envelope")
	}
	key := Key{Region: e.Region, TenantID: e.TenantID, EventID: e.EventID}
	return store.InsertOnce(ctx, key, e)
}
```

This is an envelope guard, not a complete ingestion service. Authentication must establish the tenant independently of the event body, and trusted routing must select the permitted region. The duration and usage payload still needs its own validation. Version 1 is the sole accepted version in this sketch; accepting a new version requires a reviewed compatibility change.

Do not acknowledge successful persistence after an insertion error. Route rejected records to an approved, scoped recovery path with an observable failure signal. Replaying that path should reuse the original event identity. Otherwise, the recovery mechanism itself changes the evidence being investigated.

## Make region and deletion part of the selection exercise

Treat US and EU placement as an explicit application requirement. Ask where ingestion, indexing, replicas, exports, and recovery copies will reside, and require an answer for every selected deployment configuration. A regional query endpoint alone does not prove the complete data path meets that requirement. The cited erasure provision also does not, by itself, establish a universal EU-only storage rule.

GDPR Article 17 provides a right to erasure under specified conditions and includes exceptions. Avoid translating that into either “delete every log immediately” or “audit-like logs are exempt.” Establish the applicable retention basis and erasure obligations with the responsible privacy and legal owners, then test the technical implementation against that policy. Calling a record audit-like is not a retention decision.

Rollback must respect deletion too.

Include a synthetic user reference in the fixture, apply the approved deletion process, and then exercise recovery and replay. Verify that an older reader, a restored index, or a delayed delivery does not make deleted information searchable again contrary to policy. Record how unresolved deletion work is surfaced. This is where the selection discussion reaches beyond search speed: recovery behavior can determine whether the operational policy survives a rollback.

## Verify the release, then rehearse the reversal

Use the same evidence package for every candidate. Record the configuration, access scope, dataset, query definitions, and acceptance results. Keep production patient data out of this exercise. The following checks are proposed acceptance criteria, not assertions that any backend already passes them.

| Exercise | Required observation |
| --- | --- |
| Search by request, then by user reference | Results remain inside the authorized tenant and region. |
| Redeliver one event; execute a new attempt | The replay adds no logical observation; the new attempt remains visible. |
| Delay a terminal event across a release reversal | Both releases' records remain interpretable and the delayed event becomes searchable. |
| Withhold usage for one attempt | Cost completeness stays pending instead of becoming a zero estimate. |
| Apply deletion, then restore or replay | Search behavior continues to satisfy the approved deletion policy. |

Set numerical latency and freshness thresholds from the application's operational requirements before running the trial. Measure query latency separately from event visibility delay. A quick response containing yesterday's terminal state would not meet a requirement for investigating the current run, even if its query timing looked good.

During rollout, compare run and attempt coverage alongside duration and usage completeness. If a signal regresses, stop expanding the cohort and preserve the evidence needed to distinguish changed execution from changed reporting. A lower displayed cost is not an improvement until the missing-observation check passes.

For reversal, return traffic or scheduled work to the approved prior release while retaining compatible readers and the required event history. Confirm the release marker on newly emitted records. Then repeat the request lookup for the run that crossed the boundary, including its late terminal event and every execution attempt. Restoring a process version is only one step in restoring an explainable system.

Choose the backend configuration that passes these tests and fits the team's capacity to operate it. Managed operation can move some infrastructure work outside the application team; self-hosting keeps more of that work inside it. Neither arrangement substitutes for demonstrated tenant scope, recovery behavior, and measurement completeness. For this workload, the decisive artifact is a rollback rehearsal that another on-call engineer can repeat.

## References

- The Twelve-Factor App, Logs: https://12factor.net/logs
- GDPR Article 17, Right to erasure: https://gdpr-info.eu/art-17-gdpr/
