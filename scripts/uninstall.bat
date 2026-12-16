@echo off
setlocal EnableExtensions DisableDelayedExpansion
chcp 65001 >nul 2>&1

set "OH_BROS_SCRIPT=%~f0"

set "PS_RUNNER=$source = [IO.File]::ReadAllText($env:OH_BROS_SCRIPT); $sections = $source -split '(?m)^:ps_(\w+)\r?$'; $index = [Array]::IndexOf($sections, $env:PS_SECTION); if ($index -lt 1) { exit 1 }; & ([scriptblock]::Create($sections[$index + 1]))"
set "ARGS_VALID="
set "ARGUMENTS_EMPTY=0"
set "SHOW_HELP=0"
set "NO_PAUSE=0"
set "PURGE_MODE="
set "UNINSTALL_SCOPE=all"
set "PROJECT_DIR="
set "AUTO_YES=0"
set "REMOVE_FAILED=0"

REM Capture raw arguments in a comment with a fixed first token. This
REM prevents user data from being parsed as commands or as REM's help switch.
set "ARG_FILE="
for /f "delims=" %%T in ('powershell.exe -NoProfile -NonInteractive -Command "[Console]::OutputEncoding = [Text.UTF8Encoding]::new($false); [IO.Path]::GetTempFileName()"') do set "ARG_FILE=%%T"
if not defined ARG_FILE (
    echo [ERROR] 无法创建参数校验所需的临时文件。
    exit /b 1
)
(
    @setlocal DisableExtensions
    @set PROMPT=#
    @echo on
    for %%A in (%%A) do rem OH_BROS_ARGS [%*]END
    @echo off
    @endlocal
) >"%ARG_FILE%"
set "PS_SECTION=arguments"
for /f "delims=" %%A in ('powershell.exe -NoProfile -NonInteractive -Command "%PS_RUNNER%"') do set "%%A"
del /q "%ARG_FILE%" >nul 2>&1

setlocal EnableDelayedExpansion
if not defined ARGS_VALID goto :fail
if "!SHOW_HELP!"=="1" goto :show_help
goto :args_done

:show_help
echo Oh-Bros Windows 一键卸载脚本
echo.
echo 用法: uninstall.bat [选项]
echo   --scope ^<范围^>        global ^| project ^| all ^(默认 all^)
echo   --project-dir ^<路径^>  指定项目目录 ^(默认当前目录^)
echo   --keep-config         卸载时保留全局配置与账本
echo   --purge               在 global/all 范围内一并清除全局配置、账本和缓存
echo   -y, --yes             跳过确认，未指定 --purge 时保留配置
echo   --no-pause            结束时不暂停
echo   -h, --help            显示帮助信息
echo.
echo project 范围仅移除项目插件。global/all 范围通过 CLI 清理共享 worktree。
exit /b 0

:args_done
echo   Oh-Bros 一键卸载程序 ^(Windows^)
if "!UNINSTALL_SCOPE!"=="project" (
    if "!PURGE_MODE!"=="1" goto :confirm_purge
    goto :uninstall_project
)
if not defined PURGE_MODE (
    set "PURGE_MODE=0"
    if "!AUTO_YES!"=="0" (
        echo [1] 标准卸载，保留全局配置与账本
        echo [2] 彻底卸载，同时清除全局配置、账本和缓存
        echo [0] 取消
        set "MENU_CHOICE="
        set /p "MENU_CHOICE=请输入选项编号 [1/2/0] (默认 0): "
        if "!MENU_CHOICE!"=="2" set "PURGE_MODE=1"
        if not "!MENU_CHOICE!"=="1" if not "!MENU_CHOICE!"=="2" goto :cancel
    )
)
if "!PURGE_MODE!"=="1" goto :confirm_purge
goto :uninstall_global

:confirm_purge
if not "!UNINSTALL_SCOPE!"=="project" if not defined USERPROFILE (
    echo [ERROR] USERPROFILE 为空，无法安全清除全局数据。
    goto :fail
)
if "!AUTO_YES!"=="0" (
    if "!UNINSTALL_SCOPE!"=="project" (
        echo 此操作将移除项目插件。
    ) else (
        echo 此操作将移除全局配置、账本、缓存和共享 worktree。
    )
    set "CONFIRM_PURGE="
    set /p "CONFIRM_PURGE=确认继续？[Y/N] (默认 N): "
    if /i not "!CONFIRM_PURGE!"=="Y" goto :cancel
)
if "!UNINSTALL_SCOPE!"=="project" goto :uninstall_project
goto :uninstall_global

:cancel
echo 已取消卸载。
goto :done_ok

:uninstall_project
if not defined PROJECT_DIR set "PROJECT_DIR=!CD!"
set "REMOVE_DIR=!PROJECT_DIR!\.agents\plugins\oh-bros"
call :remove_directory
if "!REMOVE_FAILED!"=="1" goto :fail
echo [OK] 项目插件清理完成。
goto :done_ok

:uninstall_global
if defined USERPROFILE set "PATH=!USERPROFILE!\.local\bin;!USERPROFILE!\.cargo\bin;!PATH!"
if defined UV_TOOL_BIN_DIR set "PATH=!UV_TOOL_BIN_DIR!;!PATH!"
echo [1/3] 正在清理指定范围的插件及共享 worktree...
where.exe oh-bros.exe >nul 2>&1
if errorlevel 1 (
    echo [WARN] 未找到 oh-bros，跳过 CLI 的 worktree 清理步骤。
) else (
    set "PS_SECTION=uninstall"
    powershell.exe -NoProfile -NonInteractive -Command "%PS_RUNNER%"
    if errorlevel 1 set "REMOVE_FAILED=1"
)

echo [2/3] 正在核验与清理残留目录...
if defined USERPROFILE if not defined OH_BROS_GLOBAL_PLUGIN_DIR (
    set "REMOVE_DIR=!USERPROFILE!\.gemini\config\plugins\oh-bros"
    call :remove_directory
)
if "!UNINSTALL_SCOPE!"=="all" (
    if not defined PROJECT_DIR set "PROJECT_DIR=!CD!"
    set "REMOVE_DIR=!PROJECT_DIR!\.agents\plugins\oh-bros"
    call :remove_directory
)
if "!PURGE_MODE!"=="1" (
    set "REMOVE_DIR=!USERPROFILE!\.oh-bros"
    call :remove_directory
)
if "!REMOVE_FAILED!"=="1" goto :fail

echo [3/3] 正在检查 uv 全局工具...
where.exe uv.exe >nul 2>&1
if errorlevel 1 (
    echo [WARN] 未找到 uv，跳过 uv 全局工具卸载。
) else (
    set "PS_SECTION=stop_tool"
    powershell.exe -NoProfile -NonInteractive -Command "%PS_RUNNER%"
    if errorlevel 1 (
        echo [ERROR] 无法确认 Oh-Bros 文件锁已释放，请关闭 Antigravity 后重试。
        goto :fail
    )
    set "PS_SECTION=uninstall_uv"
    powershell.exe -NoProfile -NonInteractive -Command "%PS_RUNNER%"
    if errorlevel 1 (
        echo [ERROR] uv 全局工具检查或卸载失败。
        goto :fail
    )
)
echo [OK] 所选范围的卸载步骤已完成。
goto :done_ok

:remove_directory
if not exist "!REMOVE_DIR!" exit /b 0
rmdir /s /q "!REMOVE_DIR!"
if errorlevel 1 (
    set "REMOVE_FAILED=1"
    echo [ERROR] 目录删除命令失败: !REMOVE_DIR!
)
if exist "!REMOVE_DIR!" (
    set "REMOVE_FAILED=1"
    echo [ERROR] 目录仍然存在: !REMOVE_DIR!
)
exit /b 0

:fail
echo.
echo [FAILED] 卸载过程中发生错误，请检查上方日志。
call :pause_if_explorer
exit /b 1

:done_ok
call :pause_if_explorer
exit /b 0

:pause_if_explorer
if "!NO_PAUSE!"=="1" exit /b 0
if not "!ARGUMENTS_EMPTY!"=="1" exit /b 0
set "PS_SECTION=pause"
powershell.exe -NoProfile -NonInteractive -Command "%PS_RUNNER%" >nul 2>&1
if not errorlevel 1 pause
exit /b 0

:ps_pause
$ErrorActionPreference = 'Stop'
try {
    if ($env:CI -or -not [Environment]::UserInteractive -or [Console]::IsInputRedirected) { exit 1 }
    $self = Get-CimInstance Win32_Process -Filter "ProcessId = $PID"
    $shell = Get-CimInstance Win32_Process -Filter "ProcessId = $($self.ParentProcessId)"
    $parent = Get-CimInstance Win32_Process -Filter "ProcessId = $($shell.ParentProcessId)"
    if ($shell.Name -ne 'cmd.exe' -or $parent.Name -ne 'explorer.exe' -or
        $shell.SessionId -eq 0 -or $shell.SessionId -ne $parent.SessionId) { exit 1 }
    $scriptPath = [regex]::Escape($env:OH_BROS_SCRIPT)
    if ($shell.CommandLine -match ('\A(?:"[^"]+"|\S+)\s+/c\s+"*' + $scriptPath + '[" ]*\z')) { exit 0 }
} catch {}
exit 1

:ps_arguments
$ErrorActionPreference = 'Stop'
[Console]::OutputEncoding = [Text.UTF8Encoding]::new($false)
function Stop-InvalidArgument([string]$message) {
    [Console]::Error.WriteLine('[ERROR] ' + $message)
    exit 1
}

$lines = @([IO.File]::ReadAllLines($env:ARG_FILE) | Where-Object { $_.Length -gt 0 })
$capturePattern = '\A#rem OH_BROS_ARGS \[(?<arguments>.*)\]END \z'
if ($lines.Count -ne 1 -or $lines[0] -cnotmatch $capturePattern) {
    Stop-InvalidArgument '无法读取命令行参数。'
}
$remaining = $Matches.arguments
$arguments = [Collections.Generic.List[string]]::new()
$argumentPattern = '\A[\s,;=]*(?:"([^"]*)"|([^\s",;=]+))(?=[\s,;=]|\z)'
while ($remaining -notmatch '\A[\s,;=]*\z') {
    $match = [regex]::Match($remaining, $argumentPattern)
    if (-not $match.Success) { Stop-InvalidArgument '参数包含无效的双引号。' }
    $value = if ($match.Groups[1].Success) { $match.Groups[1].Value } else { $match.Groups[2].Value }
    $arguments.Add([string]$value)
    $remaining = $remaining.Substring($match.Length)
}

function Read-OptionValue([ref]$index, [string]$option) {
    $index.Value++
    if ($index.Value -ge $arguments.Count -or [string]::IsNullOrWhiteSpace($arguments[$index.Value])) {
        Stop-InvalidArgument "$option 需要指定参数值。"
    }
    return $arguments[$index.Value]
}

$options = @{ }
for ($index = 0; $index -lt $arguments.Count; $index++) {
    switch ($arguments[$index]) {
        { $_ -in '-h', '--help', '/?' } { $options.SHOW_HELP = 1 }
        '--no-pause' { $options.NO_PAUSE = 1 }
        '--purge' { $options.PURGE_MODE = 1 }
        '--keep-config' { $options.PURGE_MODE = 0 }
        { $_ -in '-y', '--yes' } { $options.AUTO_YES = 1 }
        '--scope' {
            $scope = Read-OptionValue ([ref]$index) '--scope'
            if ($scope -cnotin 'global', 'project', 'all') {
                Stop-InvalidArgument '--scope 只接受 global、project 或 all。'
            }
            $options.UNINSTALL_SCOPE = $scope
        }
        '--project-dir' {
            $directory = Read-OptionValue ([ref]$index) '--project-dir'
            if ($directory -match '[\x00-\x1f"*?<>|]') {
                Stop-InvalidArgument '--project-dir 包含无效的 Windows 路径字符。'
            }
            try {
                $directory = [IO.Path]::GetFullPath($directory).TrimEnd([char[]]@('\', '/'))
                if ($directory -match '\A[A-Za-z]:\z') { $directory += '\.' }
            } catch {
                Stop-InvalidArgument '--project-dir 需要有效的 Windows 目录路径。'
            }
            $options.PROJECT_DIR = $directory
        }
        default { Stop-InvalidArgument '未知参数。请使用 --help 查看用法。' }
    }
}
if ($arguments.Count -eq 0) { $options.ARGUMENTS_EMPTY = 1 }
foreach ($option in $options.GetEnumerator()) {
    Write-Output ('{0}={1}' -f $option.Key, $option.Value)
}
Write-Output 'ARGS_VALID=1'

:ps_uninstall
$ErrorActionPreference = 'Stop'
[Console]::OutputEncoding = [Text.UTF8Encoding]::new($false)
$env:PYTHONIOENCODING = 'utf-8'
$arguments = @('uninstall', '--json', '--scope', $env:UNINSTALL_SCOPE)
if ($env:PROJECT_DIR) { $arguments += '--project-dir=' + $env:PROJECT_DIR }
if ($env:PURGE_MODE -eq '1') { $arguments += '--purge' }
$result = & oh-bros.exe @arguments
if ($LASTEXITCODE -ne 0) { exit 1 }
$result = ($result -join [Environment]::NewLine) | ConvertFrom-Json
if ($result.ok -ne $true) { exit 1 }

$failed = $false
foreach ($directory in $result.removed) {
    if ($directory -and (Test-Path -LiteralPath $directory)) {
        [Console]::Error.WriteLine('[ERROR] CLI cleanup left a directory in place: ' + $directory)
        $failed = $true
    }
}
if ($failed) { exit 1 }

:ps_uninstall_uv
$ErrorActionPreference = 'Stop'
$installedTools = & uv.exe tool list
if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }
if ($installedTools -match '^oh-bros(?:\s|\z)') {
    & uv.exe tool uninstall oh-bros
    exit $LASTEXITCODE
}
Write-Output 'Oh-Bros is absent from the uv tool list.'

:ps_stop_tool
$ErrorActionPreference = 'Stop'
[Console]::OutputEncoding = [Text.UTF8Encoding]::new($false)
$tools = & uv.exe tool dir
if ($LASTEXITCODE -ne 0 -or -not $tools -or -not [IO.Path]::IsPathRooted($tools)) {
    throw 'Unable to locate the uv tool directory.'
}
$prefix = [IO.Path]::GetFullPath((Join-Path $tools 'oh-bros')) + '\'
# Include oh-bros-mcp.exe, oh-bros.exe, python.exe, pythonw.exe and any other
# tool-local launchers. Never stop other installations by process name.
for ($attempt = 0; $attempt -le 3; $attempt++) {
    $holders = @(Get-CimInstance Win32_Process | Where-Object {
        $_.ExecutablePath -and $_.ExecutablePath.StartsWith($prefix, [StringComparison]::OrdinalIgnoreCase)
    })
    if (!$holders.Count) { return }
    if ($attempt -eq 3) { throw 'Oh-Bros files still in use. Close Antigravity and retry.' }
    foreach ($holder in $holders) {
        Stop-Process -Id $holder.ProcessId -Force -ErrorAction SilentlyContinue
    }
    Start-Sleep -Milliseconds 350
}
