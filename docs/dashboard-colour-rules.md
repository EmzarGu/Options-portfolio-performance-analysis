# Dashboard colour rules

Colour in the web dashboard carries meaning, not the sign of a number.
Green means good news, red means bad news, whatever the sign. The same rule
applies to charts, tables, KPI tiles and markers. The iOS app should follow
it when it colours the same figures (the backend sends bands; the client
owns colours).

| Colour | Meaning | Token |
| --- | --- | --- |
| Green | Good news: a gain, a month on target, a trade inside the target range | `--color-positive` (`--text-positive` for figures) |
| Red | Bad news: a loss, a negative month, an in-the-money risk | `--color-negative` (`--text-negative` for figures) |
| Amber | Caution: below the monthly floor, outside the target range, or a cost that is not a realised loss (cap drag, upside foregone, amount still to earn) | `--color-attention` |
| Blue | Above target | `--color-info` (`--text-info` for figures) |
| Teal | The strategy itself, as a series (Cumulative Growth line, Actual path bars) | `--color-accent` |
| Grey | No judgement: goals, benchmarks and hypothetical comparisons (Target P&L, benchmark lines, hold counterfactual) | `--color-counterfactual`, `--color-benchmark` |

## Rules by figure type

- **Money figures** (P&L, premiums, balances): gain green, loss red, zero neutral.
- **Costs that are not realised losses**: amber when above zero. Covered-call
  cap drag, "Current price above strike" and covered-call upside foregone.
- **Returns against the monthly target** (RoAC, projected RoAC): red below 0,
  amber from 0 to the floor, green from the floor to the target, blue above
  the target (`bandTone` for text, `returnBandColor` for charts). The floor
  and target come from the monthly target band setting (1.5% and 2.0% by
  default).
- **Monthly bar charts**: Monthly Return vs Target, Monthly P&L and the
  Performance "P&L by Options Cycle" chart all colour each month by that
  month's return band, so the same month has the same colour everywhere.
  Monthly P&L uses the projected RoAC; the options-cycle chart uses the
  realized RoAC of that month.
- **Decision Lab strike buckets**: put buckets inside the target delta range
  (`PUT_TARGET_RISK`, 15-25%) are green, buckets outside it amber, and any
  bucket with a lifecycle loss red. Call buckets are not judged by range:
  profit green, loss red.
- **Comparison charts** (Assignment Quality Lab): colour names the series.
  Actual path is teal, the hold counterfactual is grey, and only the
  difference (actual less hold) carries news: green when the wheel beat hold,
  red when hold beat the wheel, amber when they are within 2% of assigned
  capital. A negative hold result is not coloured red: holding would have
  lost money, which is good news for the wheel decision.
- **Goals and hypotheticals in tables** (Target P&L, Hold total, Gross hold):
  plain text.

Change history: introduced on 2026-12-08 after the navy design system
(2026-12-04) had made on-target months, P&L bars and strike buckets grey.
