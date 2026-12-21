# L2 market data contract

Every venue and product adapter targets the same inputs to
[`Book::replace` and `Book::update`](../src/book/l2.rs). These are Strait's
admission rules. A feed may use a different wire representation. Document the
mapping for each product, including which properties the venue guarantees,
which the adapter establishes, and which the book checks at runtime.

## Shared inputs

One batch belongs to one instrument, product and venue. The connector checks
identity, cycle and sequence eligibility before applying it. Keep the instrument's
price and quantity units with its [scales and levels](../src/market_data.rs).
Prices are positive and quantities are nonnegative absolute amounts at a price.
Convert exactly and reject unsupported scales, overflow and precision loss.
The batch scales must match the book.

| Rule | Snapshot replacement | Incremental update |
| --- | --- | --- |
| Scope | Replace both sides within the supplied snapshot depth | Change only named prices |
| Input order | Bids strictly descending, asks strictly ascending | Bids strictly descending, asks strictly ascending |
| Repeated price on one side | Reject before filtering zero quantities | Reject, including repetitions involving a deletion |
| Zero quantity | Omit from the replacement | Delete the price if present |
| Empty side | Clear that side | Leave that side unchanged |
| Book capacity | Each input side must fit the per-side limit | Each final side must fit the per-side limit |

Both operations take prices from best to worst. Strict order proves uniqueness
within a side. Empty and single-entry sides pass the order check. The book
stores both sides in ascending order internally.
Validate both sides before changing either. Never truncate or evict to fit.

## Connector responsibilities

Bound the total entries across bids and asks, including deletions, before
passing a batch to the book. Enforce this for live and replayed inputs. If
normalization expands a message, bound the expanded batch as well. The
[Spot decoder](../src/connector/binance/spot/sbe.rs) enforces
`max_levels_per_message` for both snapshots and increments. Direct callers
of the book must provide their own input bounds.

Preserve event order across messages. Keep wire decoding, snapshot alignment,
sequence rules and recovery in the product connector. A sequence range already
covered by the book is distinct from a repeated price in an advancing event.

If a feed deviates from the table, define a bounded conversion that preserves
the feed's semantics before calling the book. For example, resolve multiple
changes to a price using the documented event order before sorting. A signed
delta needs a known starting quantity and checked arithmetic under the writer's
ownership. Reject an event if its final quantities cannot be established exactly.
Never assume the last entry wins across all venues.

The book checks scales, price order and per-side capacity. The writer
commits sequence progress only after successful application. Failure of a
required advancing event invalidates the cycle. Follow the product's bounded
recovery or stop policy before publishing usable state again.

For [Binance Spot](spot-writer.md#bounded-book-baseline), the writer passes
decoded snapshots and increments directly to the book. An increment ordering violation triggers bounded
resynchronization. The [Spot snapshot decoder](../src/connector/binance/spot/snapshot.rs)
checks order at decode time and also requires positive quantities and an uncrossed, unlocked
snapshot. These stricter snapshot checks belong to that connector.

See [connector acceptance](testing.md#connector-acceptance) for the checks
required when adding or changing a feed.
