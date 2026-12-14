# Dashboard update notes

## 2026-12-14

This update improves the accuracy and completeness of the existing dashboard.

- Treats numeric ANALYZE metric values such as `100` and `100.0` consistently when separating first-time statistics collection from refreshes. Refresh counts may change.
- Applies growth and other-storage row limits per catalog, so selecting a catalog does not lose its tables to a global limit.
- Handles zero denominators in PO success rates and storage ratios, and calculates the overhead ratio from unrounded bytes.
- Excludes shallow clones consistently from the action and other-storage lists.
- Includes large clustering rewrites with no earlier clustering recorded in the comparison window.
- Corrects recovery-window guidance and displays fractional TB in the PO VACUUM counter.

No new system tables or permissions are required. The pages, thresholds and deployment targets are unchanged. Existing workspace dashboards receive the fixes only after their bundle is redeployed.
