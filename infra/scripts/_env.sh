# Sourced by the other scripts: makes kind/helm findable from Git Bash on Windows and checks prerequisites.

# winget installs kind/helm under %LOCALAPPDATA%\Microsoft\WinGet\Packages; Git Bash often can't see the Links shims.
if [[ -n "${LOCALAPPDATA:-}" ]]; then
  _wg="$(cygpath -u "$LOCALAPPDATA" 2>/dev/null || echo "$LOCALAPPDATA")/Microsoft/WinGet/Packages"
  for d in "$_wg"/Kubernetes.kind_* "$_wg"/Helm.Helm_*/windows-amd64; do
    [[ -d "$d" ]] && PATH="$PATH:$d"
  done
  export PATH
fi

preflight() {
  local missing=0
  for t in docker kubectl kind helm; do
    if ! command -v "$t" >/dev/null 2>&1; then
      echo "MISSING: $t" >&2; missing=1
    fi
  done
  if [[ $missing == 1 ]]; then
    echo "Install on Windows: Docker Desktop (includes kubectl), then: winget install Kubernetes.kind Helm.Helm" >&2
    exit 1
  fi
  if ! docker info >/dev/null 2>&1; then
    echo "Docker is not running. Start Docker Desktop and retry." >&2
    exit 1
  fi
  local mem_gb
  mem_gb=$(( $(docker info --format '{{.MemTotal}}') / 1024 / 1024 / 1024 ))
  if (( mem_gb < 10 )); then
    echo "WARNING: Docker has only ${mem_gb} GB RAM; the platform needs ~10 GB+ (Docker Desktop -> Settings -> Resources / .wslconfig)." >&2
  fi
}
