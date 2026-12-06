# Cutover Reconciliation: Auditing DNS Drift with Application Logs and Live Reads

A marketplace hostname cutover needs a rollback decision backed by both recorded intent and observed publication. The least complex useful design pairs an append-only change ledger with a scheduled reconciliation read. In the example runbook below, the page says: `checkout.example.com: publication differs from approved generation 42; rollback target retained`. The on-call sees the expected record set, the observed answers, their collection times, and the last completed reconciliation. That is enough to start investigating; it is not enough to declare the entire change history complete.

TL;DR: Application logs establish the changes your application recorded. Live DNS reads establish what a particular observation returned. Neither alone proves complete history. For a hostname cutover with a rollback path, reconcile a versioned intended record set against publication evidence, and monitor whether the reconciliation job actually completed. Keep rollback authorized separately from detection.

## What should have fired before the rollback page?

Start with the missing signal: the approved hostname change had no fresh observation attached to it. A scheduler accepting a job is not evidence that the job ran, and a worker starting is not evidence that its DNS read finished. In this proposed runbook, record each stage separately: change approved, write attempted, write acknowledged, observation collected, comparison completed. A missing observation needs its own alert condition. Otherwise a quiet comparison dashboard can mean either agreement or an absent worker.

Silence proves nothing.

Use generation 42 as an illustrative change identifier, not a DNS protocol field. The approved intent moves `checkout.example.com` from `edge-old.example.net` to `edge-new.example.net` using a CNAME record. Retain generation 41 as the rollback candidate, including its complete managed record set. These names and generations are example data. The operational question is whether the currently approved generation agrees with what was read, not whether the last application log line contains the word success.

Work backwards from the page. Did a read observe a mismatch? Was the read fresh enough for the decision? Did it describe the same intended generation the worker compared? If any answer is unknown, classify the evidence as incomplete and investigate collection before taking a corrective action. A mismatch and an unavailable observation should not share the same alert label. They require different responses.

This is an audit evidence problem with a scheduling dependency. A ledger without observations cannot establish publication. Observations without a durable ledger cannot explain who authorized the cutover or why the rollback target was chosen.

## Can application logs and live DNS reads prove complete history?

An application log can support a claim about a recorded request, its actor, and the result returned to that application, provided those fields were actually captured. It cannot establish that every possible writer used that application. Define the claim narrowly: complete history of this application's recorded changes during a stated retention interval. A broader claim requires evidence about other write paths, missing events, and retention.

Don't promote one application's history into a complete zone history.

A live read has a different boundary. DNS queries specify a name, type, and class; a successful query for one record type does not enumerate the zone. RFC 1035 defines the query fields and zone transfer protocol. Label a targeted CNAME lookup as a targeted lookup. If an authorized zone transfer or another inventory mechanism supplies the managed scope, record that acquisition method explicitly instead of calling a handful of successful queries a full zone snapshot.

| Evidence | Useful claim | Unresolved question |
| --- | --- | --- |
| Application change ledger | This application recorded this intent and outcome | Were there changes through another writer? |
| Targeted authoritative read | This server returned this answer for this question at this time | Did other authoritative servers agree? |
| Recursive resolver read | This resolver returned this answer at this time | Does its cached answer match current authoritative publication? |
| Retained observation series | These sampled states were observed in sequence | Did an intermediate state occur between samples? |

The last boundary matters during an audit. Even repeated agreement cannot reconstruct an unobserved change that was introduced and removed between samples. Describe the sampling interval and any collection gaps. Historical completeness is an evidence claim with a scope, not a property conferred by a green status badge. Consider an illustrative polling schedule of 60 seconds: a read at the start and another at the end can agree even if a different target was published and removed in between. That is an information gap, not proof of misconduct. More frequent reads reduce the unobserved interval but do not establish who made an intervening change. To support that claim, retain evidence from the relevant write paths and state what the capture process covers.

Keep that limitation visible.

RFC 1034 describes authoritative data, resolvers, and caching. That distinction changes the cutover runbook: collect authoritative observations to assess publication, then use selected recursive observations to assess the answers those resolvers return. Record both. A cached old answer and an authoritative mismatch are different findings, even if the customer-facing symptom looks similar. RFC 2308 also defines negative caching, so a previously absent name needs explicit consideration; a later positive publication does not make every cached negative answer disappear immediately.

For this hostname change, compare the managed CNAME record set rather than every unrelated record in the zone. Normalize equivalent name representations and record ordering before comparison, while retaining raw responses for review. Include TTL in the approved policy if the cutover depends on it. Treat TTL as a separate field from the target so that a target match cannot conceal a TTL deviation. Do not apply hostname normalization indiscriminately to arbitrary record data.

## Instrument the reconciliation job as a delivery pipeline

Give each change a durable generation and each observation an identity. Store the queried name and type, intended generation, observation time, collection method, responder, answer, and read outcome. Preserve the approval and the write result separately. This makes the evidence navigable when the write succeeded but the observation job was delayed.

An observation mustn't overwrite its predecessor.

The following Go example is a small decision function for an already normalized, single-record CNAME observation. It is deliberately narrower than a DNS client or a zone comparator. The collector must validate the response, normalize the names, and distinguish a successful empty answer from a failed read before calling it. The caller supplies the maximum observation age from the runbook; there is no universal timeout hidden in the function.

```go
package audit

import "time"

type Intent struct {
    Generation uint64
    Target     string
    TTL        uint32
}

type Observation struct {
    Generation uint64
    Collected  time.Time
    ReadOK     bool
    Present    bool
    Target     string
    TTL        uint32
}

func Compare(want Intent, got Observation, now time.Time, maxAge time.Duration) string {
    if maxAge <= 0 || !got.ReadOK || got.Collected.IsZero() {
        return "evidence_missing"
    }
    if got.Generation != want.Generation {
        return "generation_changed"
    }
    age := now.Sub(got.Collected)
    if age < 0 || age > maxAge {
        return "evidence_stale"
    }
    if !got.Present || got.Target != want.Target || got.TTL != want.TTL {
        return "publication_drift"
    }
    return "matched"
}
```

The generation on an observation is the collector's association with an intent.

It is not something a DNS server returns. Recheck the current approved generation before committing the comparison result; if it changed while the query was in flight, schedule a new comparison. Otherwise a slow worker can attach a perfectly valid answer to an obsolete decision.

Make result storage idempotent.

A reasonable proposed uniqueness key is the change generation plus observation identity and comparison policy version. Retrying the same delivered job should preserve the existing result. A genuinely new read gets a new observation identity, even if the answer is identical. Counting duplicate deliveries as independent confirmations would make a retry storm look like stronger evidence.

Instrument completion time, oldest pending generation, observation age, and read failures. Keep the hostname and generation in evidence records or structured event fields; decide deliberately whether they belong in metric labels, since the desired diagnostic detail has a storage and cardinality cost. The operational win is a direct path from a page to the evidence that caused it.

Test the boundaries before deployment. Feed the decision function a fresh match, a fresh mismatch, a failed read, an expired observation, and a changed generation. At the worker level, replay one delivery twice and verify that it creates one comparison result. Then delay a read until after a newer approval and verify that the older worker cannot overwrite the current verdict. These checks exercise the cutover hazards the runbook depends on.

## Make rollback a guarded action, then price the alert noise

On a publication-drift page, first confirm that the alert still refers to the current approved generation. Inspect the authoritative observations and their timestamps. Compare the recursive observations separately. If collection failed, restore the evidence path; a failed read does not establish that the intended record is absent.

Rollback is another approved change.

Use the retained record set as its target, issue a new generation, and observe the resulting publication. Before writing, recheck that the cutover generation is still current. This guard belongs in the write path, not only in the page handler: a delayed rollback job must not replace a newer authorized deployment. Use the same durable operation identity when retrying that rollback, and reconcile after an uncertain write result before deciding what to attempt next.

A publication match does not by itself establish that checkout is healthy.

Keep application health checks in the cutover plan and retain the old serving path for the agreed rollback window. The record comparison answers a DNS evidence question; the marketplace still needs an explicit service-level acceptance decision.

Choose the observation cadence and page threshold together. A short cadence creates more collection work and retained evidence. A long cadence leaves larger unobserved intervals. Requiring confirmation from later observations can suppress transient findings, but it delays detection; two queued deliveries of the same observation provide no such confirmation. Document those trade-offs in the policy used to produce the audit record.

Do not derive one propagation deadline from the TTL visible in a new answer. The runbook must account for the previously published records and the caching behavior being observed. Use a stated publication window for authoritative reconciliation, a separate freshness requirement for collection, and a separately defined acceptance window for recursive observations. During the cutover, expose pending observations as pending rather than manufacturing agreement.

Close the incident by recording which evidence was missing, which condition paged, and which change was authorized. If the first useful signal was a customer symptom, move detection earlier by monitoring the absent or late reconciliation result. That is a concrete instrumentation change, not a request to add another generic dashboard.

Finally, review the cost of a threshold that is too tight. A page on every expected cached answer can consume the same on-call attention needed for a real authoritative mismatch. A threshold that is too loose leaves intent and publication divergent without timely review. Keep informational evidence during the expected transition, page on the documented persistence or collection-gap condition, and revisit the threshold using retained observations. The goal is an actionable rollback decision with an honest account of what was observed.

## References

The DNS references below support the distinctions between authoritative data, cached answers, query scope, and negative caching. RFC 7489 supplies a narrower example of DNS-based policy discovery through TXT records; it is not a specification for complete zone audit history or hostname rollback. The ledger, generation checks, and alert policy in this note are proposed operational design choices.

## Further reading

- RFC 1034, Domain Names: Concepts and Facilities: https://datatracker.ietf.org/doc/html/rfc1034
- RFC 1035, Domain Names: Implementation and Specification: https://datatracker.ietf.org/doc/html/rfc1035
- RFC 2308, Negative Caching of DNS Queries: https://datatracker.ietf.org/doc/html/rfc2308
- RFC 7489, Domain-based Message Authentication, Reporting, and Conformance: https://datatracker.ietf.org/doc/html/rfc7489
