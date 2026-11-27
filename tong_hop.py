"""Tổng hợp kết quả E5B, không kết nối hoặc sửa database."""
from pathlib import Path
import sys
import pandas as pd
import matplotlib.pyplot as plt

root = Path(__file__).resolve().parent
folder = Path(sys.argv[1]) if len(sys.argv) > 1 else root / 'results/run_20261127_140014_274030'
source = folder / 'write_conflict_summary.csv'
if not source.exists():
    source = folder / 'experiment_5b_summary.csv'
df = pd.read_csv(source)
summary = df.groupby(['dbms', 'concurrency'], as_index=False).agg(
    runs=('repeat', 'count'), transactions=('transactions', 'sum'),
    commits=('commits', 'sum'), aborts=('aborts', 'sum'), retries=('retries', 'sum'),
    correct_runs=('correct', 'sum'), median_wall_ms=('workload_wall_ms', 'median'))
summary['aborts_per_transaction'] = summary['aborts'] / summary['transactions']
summary.to_csv(folder / 'summary_grouped.csv', index=False)
fig, ax = plt.subplots(figsize=(7, 4.5))
for name, group in summary.groupby('dbms'):
    ax.plot(group['concurrency'], group['aborts_per_transaction'], marker='o', label=name)
ax.set(xlabel='Concurrent clients', ylabel='Aborted attempts per logical transaction',
       title='Write conflict: aborted attempts under contention')
ax.set_xticks(sorted(df['concurrency'].unique()))
ax.grid(alpha=.3)
ax.legend()
fig.tight_layout()
fig.savefig(folder / 'aborts_per_transaction.png', dpi=200)
print(summary.to_string(index=False))
