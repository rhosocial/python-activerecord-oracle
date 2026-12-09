# src/rhosocial/activerecord/backend/impl/oracle/examples/partition_cli_regression.ps1
<#
.SYNOPSIS
    Live CLI regression for Oracle partition maintenance.

.DESCRIPTION
    Walks through the real backend CLI
    (``python -m rhosocial.activerecord.backend.impl.oracle partition ...``)
    against a scratch table, printing every command before its output. It is
    the command-line counterpart of ``partition_maintenance_regression.py`` and
    doubles as a walkthrough of the CLI.

    The default is a dry run: the scratch tables are created, the read-only
    commands (status, list, plan, interval, reference) run, and the tables are
    dropped. ``-Apply`` also runs the DDL-bearing commands (apply, and the
    table drop) against those scratch tables. Every command's exit code is
    checked against the expected one: 0 action, 1 refused, 2 no action,
    3 structurally absent, 4 usage.

    Connection settings come from the ``ORACLE_*`` environment variables the
    CLI reads: ``ORACLE_HOST``, ``ORACLE_PORT``, ``ORACLE_SERVICE``,
    ``ORACLE_USER`` and ``ORACLE_PASSWORD``. ``ORACLE_DATABASE`` is accepted as
    an alias for ``ORACLE_SERVICE``, so the printed commands never carry
    credentials.

.EXAMPLE
    $env:ORACLE_HOST='localhost'; $env:ORACLE_PORT='1521'
    $env:ORACLE_SERVICE='FREEPDB1'
    $env:ORACLE_USER='system'; $env:ORACLE_PASSWORD='password'
    ./partition_cli_regression.ps1 -Apply
#>
[CmdletBinding()]
param(
    [switch]$Apply
)

$ErrorActionPreference = 'Stop'

$module = 'rhosocial.activerecord.backend.impl.oracle'
$scratch = 'AR_PARTITION_CLI_REGRESSION'
$stage = 'AR_PARTITION_CLI_REGRESSION_STAGE'
$python = if ($env:PYTHON) { $env:PYTHON } else { 'python' }

$script:passed = 0
$script:skipped = 0
$script:failed = @()

function Write-Command {
    param([string[]]$Arguments)
    Write-Host ''
    Write-Host ('$ python -m {0} {1}' -f $module, ($Arguments -join ' ')) -ForegroundColor Cyan
}

function Invoke-Cli {
    param(
        [string[]]$Arguments,
        [int]$Expect = 0,
        [switch]$ApplyOnly
    )
    if ($ApplyOnly -and -not $Apply) {
        Write-Command -Arguments (@('partition') + $Arguments)
        Write-Host '# skipped (pass -Apply to run it)' -ForegroundColor DarkGray
        $script:skipped++
        return
    }
    $full = @('partition') + $Arguments
    Write-Command -Arguments $full
    & $python -m $module @full
    $code = $LASTEXITCODE
    if ($code -eq $Expect) {
        $script:passed++
    }
    else {
        $script:failed += ('{0} -> {1} (expected {2})' -f ($full -join ' '), $code, $Expect)
        Write-Host ('!! exit {0}, expected {1}' -f $code, $Expect) -ForegroundColor Red
    }
}

function Invoke-Sql {
    param(
        [string]$Sql
    )
    Write-Host ''
    Write-Host ('$ python -m {0} query {1}' -f $module, $Sql) -ForegroundColor DarkCyan
    & $python -m $module query $Sql
    if ($LASTEXITCODE -ne 0) { throw "query failed with exit $LASTEXITCODE" }
}

function Assert-Table {
    param([string]$Name)
    # A SELECT against the table itself is the existence check: it exits 0 only
    # when the table is there.
    & $python -m $module query "SELECT COUNT(*) AS N FROM $Name" *> $null
    if ($LASTEXITCODE -ne 0) { throw "table $Name is missing after setup" }
}

function Clear-Scratch {
    foreach ($name in @($scratch, $stage)) {
        & $python -m $module query "DROP TABLE $name CASCADE CONSTRAINTS" *> $null
    }
}

Write-Host "CLI regression for $module" -ForegroundColor Green
Write-Host 'connection comes from the ORACLE_* environment variables'

Clear-Scratch
Invoke-Sql @"
CREATE TABLE $scratch (
  ID NUMBER NOT NULL,
  CREATED_AT DATE NOT NULL,
  PAYLOAD VARCHAR2(255)
) PARTITION BY RANGE (CREATED_AT) (
  PARTITION P2026_01 VALUES LESS THAN (DATE '2026-02-01'),
  PARTITION P2026_02 VALUES LESS THAN (DATE '2026-03-01'))
"@
Invoke-Sql "CREATE TABLE $stage (ID NUMBER NOT NULL, CREATED_AT DATE NOT NULL, PAYLOAD VARCHAR2(255))"
Assert-Table -Name $scratch
Assert-Table -Name $stage

try {
    Invoke-Cli @('status')
    Invoke-Cli @('list', '--table', $scratch)
    Invoke-Cli @('plan', '--table', $scratch, '--op', 'add', '--definition', "p2026_03=DATE '2026-05-01'")
    Invoke-Cli -ApplyOnly @('apply', '--table', $scratch, '--op', 'add', '--definition', "p2026_03=DATE '2026-05-01'", '--yes')
    Invoke-Cli @('plan', '--table', $scratch, '--op', 'split', '--source', 'P2026_03', '--target', "p2026_03a=DATE '2026-04-01'", '--target', "p2026_03b=DATE '2026-05-01'")
    Invoke-Cli -ApplyOnly @('apply', '--table', $scratch, '--op', 'split', '--source', 'P2026_03', '--target', "p2026_03a=DATE '2026-04-01'", '--target', "p2026_03b=DATE '2026-05-01'", '--yes')
    Invoke-Cli @('plan', '--table', $scratch, '--op', 'merge', '--name', 'P2026_03A', '--name', 'P2026_03B', '--target', "p2026_03=DATE '2026-05-01'")
    Invoke-Cli -ApplyOnly @('apply', '--table', $scratch, '--op', 'merge', '--name', 'P2026_03A', '--name', 'P2026_03B', '--target', "p2026_03=DATE '2026-05-01'", '--yes')
    Invoke-Cli @('plan', '--table', $scratch, '--op', 'drop', '--name', 'P2026_03')
    Invoke-Cli -ApplyOnly @('apply', '--table', $scratch, '--op', 'drop', '--name', 'P2026_03', '--yes')
    Invoke-Cli @('plan', '--table', $scratch, '--op', 'truncate', '--name', 'P2026_01')
    Invoke-Cli -ApplyOnly @('apply', '--table', $scratch, '--op', 'truncate', '--name', 'P2026_01', '--yes')
    Invoke-Cli @('plan', '--table', $scratch, '--op', 'exchange', '--name', 'P2026_01', '--target', $stage)
    # MOVE PARTITION is plan-only: its destination tablespace is deployment-specific.
    Invoke-Cli @('plan', '--table', $scratch, '--op', 'move', '--name', 'P2026_01')
    # A RANGE table cannot be coalesced: Oracle only coalesces HASH partitions.
    Invoke-Cli -Expect 1 @('plan', '--table', $scratch, '--op', 'coalesce', '--count', '1')
    # Oracle removes partitioning only by rebuilding the table.
    Invoke-Cli -Expect 1 @('plan', '--table', $scratch, '--op', 'remove_partitioning')
    # Oracle has no subpartition suggestion protocol.
    Invoke-Cli -Expect 3 @('plan', '--table', $scratch, '--op', 'sub_add', '--strategy', 'RANGE')
    # DROP PARTITION without a name is a satisfied no-action answer.
    Invoke-Cli -Expect 2 @('plan', '--table', $scratch, '--op', 'drop')
    # A valued apply without --yes is refused as a usage error and executes nothing.
    Invoke-Cli -Expect 4 @('apply', '--table', $scratch, '--op', 'truncate', '--name', 'P2026_02')
    # Oracle-only clause previews: both are read-only.
    Invoke-Cli @('interval', '--key', 'created_at', '--interval', '1 MONTH', '--definition', "p0=DATE '2024-01-01'")
    Invoke-Cli @('reference', '--constraint', 'fk_partition_regression')
    Invoke-Cli @('list', '--table', $scratch)
    # Table lifecycle. ``build`` is the CREATE-time partition clause and
    # ``table_drop`` is the whole-table DROP; ``status --table`` reports the
    # operation matrix plus the live partitions. Neither build nor table_drop
    # has a direct-statement probe, so the equivalent-support note never
    # applies to them: a refusal prints its alternatives instead.
    Invoke-Cli @('status', '--table', $scratch)
    # Oracle's build clause needs at least one partition definition.
    Invoke-Cli @('plan', '--table', $scratch, '--op', 'build', '--key', 'CREATED_AT', '--definition', "p2026_03=DATE '2026-04-01'")
    Invoke-Cli @('plan', '--table', $scratch, '--op', 'table_drop')
    Invoke-Cli -ApplyOnly @('apply', '--table', $scratch, '--op', 'table_drop', '--yes')
}
finally {
    Clear-Scratch
}

Write-Host ''
Write-Host ('summary: passed={0} skipped={1} failed={2}' -f $script:passed, $script:skipped, $script:failed.Count)
foreach ($failure in $script:failed) {
    Write-Host "  failure: $failure" -ForegroundColor Red
}
if ($script:failed.Count -gt 0) { exit 1 }
