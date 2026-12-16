@echo off
setlocal EnableExtensions DisableDelayedExpansion
chcp 65001 >nul 2>&1

set "OH_BROS_SCRIPT=%~f0"
for %%I in ("%~dp0.") do set "SCRIPT_DIR=%%~fI"
for %%I in ("%~dp0..") do set "PARENT_DIR=%%~fI"
set "PS_RUNNER=$source = [IO.File]::ReadAllText($env:OH_BROS_SCRIPT); $sections = $source -split '(?m)^:ps_(\w+)\r?$'; $index = [Array]::IndexOf($sections, $env:PS_SECTION); if ($index -lt 1) { exit 1 }; & ([scriptblock]::Create($sections[$index + 1]))"
set "ARGS_VALID="
set "ARGUMENTS_EMPTY=0"
set "SHOW_HELP=0"
set "NO_PAUSE=0"
set "REPO_GIT_URL=https://github.com/1031193940/Oh-Bros.git"
set "DO_PROBE=0"
set "FORCE_LOCAL=0"
set "TARGET_VERSION="
set "FORCE_UPGRADE=0"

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
echo Oh-Bros Windows 一键升级脚本
echo.
echo 用法: upgrade.bat [选项]
echo   --force             即使版本相同也重新安装
echo   --local             从脚本所在的本地源码仓库重新安装
echo   --version ^<tag^>     从指定 GitHub 标签重新安装，例如 v0.1.0
echo   --probe             升级完成后运行 L3 真机兼容探针
echo   --no-pause          结束时不暂停
echo   -h, --help          显示帮助信息
exit /b 0

:args_done
echo   Oh-Bros 自动升级程序 ^(Windows^)
if defined USERPROFILE set "PATH=!USERPROFILE!\.local\bin;!USERPROFILE!\.cargo\bin;!PATH!"
if defined UV_TOOL_BIN_DIR set "PATH=!UV_TOOL_BIN_DIR!;!PATH!"
where.exe uv.exe >nul 2>&1
if errorlevel 1 (
    echo [ERROR] 未检测到 uv，请先运行 install.bat 完成首次安装。
    goto :fail
)
set "CURRENT_VER="
for /f "tokens=2" %%V in ('oh-bros.exe --version 2^>nul') do set "CURRENT_VER=%%V"
if defined CURRENT_VER (
    echo [1/5] 当前安装版本: !CURRENT_VER!
) else (
    echo [1/5] 无法读取当前版本，将执行安装。
)

set "INSTALL_SPEC="
if "!FORCE_LOCAL!"=="1" (
    call :find_local_repo
    if not defined LOCAL_REPO (
        echo [ERROR] 指定了 --local，但未找到 Oh-Bros 的本地源码目录。
        goto :fail
    )
    set "INSTALL_SPEC=!LOCAL_REPO!"
)
if defined TARGET_VERSION set "INSTALL_SPEC=git+!REPO_GIT_URL!@!TARGET_VERSION!"
if not defined INSTALL_SPEC (
    echo [2/5] 正在查询 GitHub 最新 Release...
    call :query_release
    if errorlevel 1 (
        echo [ERROR] 无法获取有效的 GitHub Release。请检查网络及 API 限额，设置 GITHUB_TOKEN，或使用 --version ^<tag^> / --local。
        goto :fail
    )
    set "REMOTE_VER=!REMOTE_TAG!"
    if /i "!REMOTE_VER:~0,1!"=="v" set "REMOTE_VER=!REMOTE_VER:~1!"
    if "!FORCE_UPGRADE!"=="0" if /i "!CURRENT_VER!"=="!REMOTE_VER!" (
        echo [OK] 当前已是最新版本 !REMOTE_TAG!。可用 --force 重新安装。
        goto :done_ok
    )
    if defined REMOTE_WHL (
        set "INSTALL_SPEC=!REMOTE_WHL!"
    ) else (
        echo [INFO] 最新 Release !REMOTE_TAG! 没有 Wheel，将从该标签的 Git 源码升级。
        set "INSTALL_SPEC=git+!REPO_GIT_URL!@!REMOTE_TAG!"
    )
)
echo [2/5] 升级源: !INSTALL_SPEC!

echo [3/5] 正在释放 Oh-Bros 工具环境的文件锁...
set "PS_SECTION=stop_tool"
powershell.exe -NoProfile -NonInteractive -Command "%PS_RUNNER%"
if errorlevel 1 (
    echo [ERROR] 无法确认 Oh-Bros 文件锁已释放，请关闭 Antigravity 后重试。
    goto :fail
)

echo [4/5] 正在安装目标版本...
uv.exe tool install --force "!INSTALL_SPEC!"
if errorlevel 1 (
    echo [ERROR] uv tool install 失败，请检查上方错误信息。
    oh-bros.exe --version >nul 2>&1
    if errorlevel 1 (
        echo [ERROR] oh_bros 缺失或无法启动。请关闭 Antigravity，重新运行 install.bat 或 upgrade.bat --force 修复安装。
    ) else (
        echo [INFO] 正在通过现有 oh-bros 恢复插件与 Hooks 注册...
        oh-bros.exe setup
        if errorlevel 1 echo [WARN] 恢复插件与 Hooks 注册失败。
    )
    goto :fail
)

echo [5/5] 正在原位刷新插件与 Hooks...
if "!DO_PROBE!"=="1" (
    oh-bros.exe setup --probe
) else (
    oh-bros.exe setup
)
if errorlevel 1 (
    echo [ERROR] oh-bros setup 执行失败。
    goto :fail
)
echo [OK] Oh-Bros 升级完成。
oh-bros.exe --version
goto :done_ok

:find_local_repo
set "LOCAL_REPO="
if "!SCRIPT_DIR:~-1!"=="\" set "SCRIPT_DIR=!SCRIPT_DIR!."
if "!PARENT_DIR:~-1!"=="\" set "PARENT_DIR=!PARENT_DIR!."
if exist "!SCRIPT_DIR!\pyproject.toml" (
    findstr.exe /L /C:"name = \"oh-bros\"" "!SCRIPT_DIR!\pyproject.toml" >nul 2>&1
    if not errorlevel 1 set "LOCAL_REPO=!SCRIPT_DIR!"
)
if not defined LOCAL_REPO if exist "!PARENT_DIR!\pyproject.toml" (
    findstr.exe /L /C:"name = \"oh-bros\"" "!PARENT_DIR!\pyproject.toml" >nul 2>&1
    if not errorlevel 1 set "LOCAL_REPO=!PARENT_DIR!"
)
exit /b 0

:query_release
set "REMOTE_TAG="
set "REMOTE_WHL="
set "PS_SECTION=release"
for /f "tokens=1,2 delims=|" %%A in ('powershell.exe -NoProfile -NonInteractive -Command "%PS_RUNNER%"') do (
    set "REMOTE_TAG=%%A"
    set "REMOTE_WHL=%%B"
)
if not defined REMOTE_TAG exit /b 1
exit /b 0

:fail
echo.
echo [FAILED] 升级未完成，请根据上方日志排查。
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
        '--probe' { $options.DO_PROBE = 1 }
        '--local' { $options.FORCE_LOCAL = 1 }
        '--force' { $options.FORCE_UPGRADE = 1 }
        '--version' {
            $version = Read-OptionValue ([ref]$index) '--version'
            if ($version -cnotmatch '\Av?[0-9A-Za-z._-]+\z') {
                Stop-InvalidArgument '--version 需要有效的 GitHub 标签，例如 v0.1.0。'
            }
            $options.TARGET_VERSION = $version
        }
        default { Stop-InvalidArgument '未知参数。请使用 --help 查看用法。' }
    }
}
if ($options.FORCE_LOCAL -and $options.TARGET_VERSION) {
    Stop-InvalidArgument '--local 和 --version 只能选择一个。'
}
if ($arguments.Count -eq 0) { $options.ARGUMENTS_EMPTY = 1 }
foreach ($option in $options.GetEnumerator()) {
    Write-Output ('{0}={1}' -f $option.Key, $option.Value)
}
Write-Output 'ARGS_VALID=1'

:ps_release
$ErrorActionPreference = 'Stop'
[Net.ServicePointManager]::SecurityProtocol = [Net.SecurityProtocolType]::Tls12
$headers = @{ 'User-Agent' = 'oh-bros-windows'; Accept = 'application/vnd.github+json' }
if ($env:GITHUB_TOKEN) { $headers.Authorization = 'Bearer ' + $env:GITHUB_TOKEN }
try {
    $release = Invoke-RestMethod -Uri 'https://api.github.com/repos/1031193940/Oh-Bros/releases/latest' `
        -Headers $headers -TimeoutSec 10 -MaximumRedirection 0
} catch {
    [Console]::Error.WriteLine('[ERROR] GitHub Release API query failed.')
    exit 1
}

$tag = $release.tag_name
if ($tag -isnot [string] -or $tag -cin '.', '..' -or $tag -cnotmatch '\Av?[0-9A-Za-z._-]+\z' -or $release.assets -isnot [array]) {
    [Console]::Error.WriteLine('[ERROR] Invalid GitHub Release response.')
    exit 1
}
$wheels = @($release.assets | Where-Object { $_.name -like '*.whl' })
if ($wheels.Count -eq 0) {
    Write-Output $tag
    exit 0
}

$prefix = 'https://github.com/1031193940/Oh-Bros/releases/download/'
$wheelPath = [regex]::Escape($tag) + '/oh_bros-[0-9A-Za-z._-]+\.whl\z'
foreach ($asset in $wheels) {
    $url = [string]$asset.browser_download_url
    if ($url.StartsWith($prefix, [StringComparison]::Ordinal) -and
        $url.Substring($prefix.Length) -cmatch ('\A' + $wheelPath)) {
        Write-Output ($tag + '|' + $url)
        exit 0
    }
}
[Console]::Error.WriteLine('[ERROR] GitHub Release wheel URL failed validation.')
exit 1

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
