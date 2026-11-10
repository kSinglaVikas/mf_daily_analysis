uv run python -m amfi_job.job "$@" || exit $?

uv run python -m amfi_job.report_table