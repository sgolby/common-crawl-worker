# Windows: "running scripts is disabled on this system"

Running `.\build.ps1` on Windows can fail with:

```
File build.ps1 cannot be loaded because running scripts is disabled on this system.
```

Windows blocks unsigned PowerShell scripts by default. Either of these gets around it without changing any system setting.

Run the script for this one command only:

```
powershell -ExecutionPolicy Bypass -File .\build.ps1
```

Or skip the script and build the two programs directly:

```
go build -o .\bin\common-crawl-worker.exe .\common-crawl\cmd\common-crawl-worker
```

```
go build -o .\bin\common-crawl-appbite.exe .\web
```
