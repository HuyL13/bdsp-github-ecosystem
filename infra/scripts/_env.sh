# Sourced by the other scripts: makes kind/helm findable from Git Bash on Windows, resolves image names and checks prerequisites.

# winget installs kind/helm under %LOCALAPPDATA%\Microsoft\WinGet\Packages; Git Bash often can't see the Links shims.
if [[ -n "${LOCALAPPDATA:-}" ]]; then
  _wg="$(cygpath -u "$LOCALAPPDATA" 2>/dev/null || echo "$LOCALAPPDATA")/Microsoft/WinGet/Packages"
  for d in "$_wg"/Kubernetes.kind_* "$_wg"/Helm.Helm_*/windows-amd64; do
    [[ -d "$d" ]] && PATH="$PATH:$d"
  done
  export PATH
fi

# --- images ----------------------------------------------------------------------------------------------
# Local/kind default: bdsp/*:tag (docker build + kind load).
# Cloud or k3s: set REGISTRY (e.g. us-central1-docker.pkg.dev/<project>/bdsp). To build without a local Docker
# (a Mac arm64 would produce arm64 images for amd64 nodes!) use BUILD_WITH=cloudbuild and GCP_PROJECT.
if [[ -n "${REGISTRY:-}" ]]; then
  SPARK_IMAGE="${SPARK_IMAGE:-$REGISTRY/spark:3.5.7-iceberg1.10.0}"
  SUPERSET_IMAGE="${SUPERSET_IMAGE:-$REGISTRY/superset:5.0.0}"
else
  SPARK_IMAGE="${SPARK_IMAGE:-bdsp/spark:3.5.7-iceberg1.10.0}"
  SUPERSET_IMAGE="${SUPERSET_IMAGE:-bdsp/superset:5.0.0}"
fi
export SPARK_IMAGE SUPERSET_IMAGE

# apply_images: manifest on stdin -> stdout, with the project's image names replaced by the configured ones.
# Optional mirrors (infra/gcp/setup-registry.sh --mirror) when Docker Hub rate-limits the nodes:
# MINIO_IMAGE, POSTGRES_IMAGE, PYTHON_IMAGE override the images used in the manifests.
apply_images() {
  local e=(-e "s|bdsp/spark:3.5.7-iceberg1.10.0|${SPARK_IMAGE}|g" -e "s|bdsp/superset:5.0.0|${SUPERSET_IMAGE}|g")
  if [[ -n "${MINIO_IMAGE:-}" ]]; then e+=(-e "s|bitnamilegacy/minio:2025.7.23|${MINIO_IMAGE}|g"); fi
  if [[ -n "${POSTGRES_IMAGE:-}" ]]; then e+=(-e "s|postgres:16-alpine|${POSTGRES_IMAGE}|g"); fi
  if [[ -n "${PYTHON_IMAGE:-}" ]]; then e+=(-e "s|python:3.11-slim|${PYTHON_IMAGE}|g"); fi
  sed "${e[@]}"
}

# build_image <tag> <dockerfile path relative to the context> <context dir>
build_image() {
  local tag=$1 dockerfile=$2 ctx=$3
  if [[ "${BUILD_WITH:-docker}" == "cloudbuild" ]]; then
    : "${GCP_PROJECT:?set GCP_PROJECT for BUILD_WITH=cloudbuild}"
    local cfg
    cfg="$(mktemp)"
    printf '%s\n' \
      'steps:' \
      '  - name: gcr.io/cloud-builders/docker' \
      '    env: ["DOCKER_BUILDKIT=1"]' \
      "    args: [\"build\", \"-t\", \"$tag\", \"-f\", \"$dockerfile\", \".\"]" \
      "images: [\"$tag\"]" > "$cfg"
    gcloud builds submit "$ctx" --project "$GCP_PROJECT" --config "$cfg"
    rm -f "$cfg"
  else
    docker build -t "$tag" -f "$ctx/$dockerfile" "$ctx"
    if [[ "${USE_EXISTING_CLUSTER:-0}" == "1" && -n "${REGISTRY:-}" ]]; then
      docker push "$tag"
    fi
  fi
}

preflight() {
  local missing=0 need=(kubectl helm)
  if [[ "${USE_EXISTING_CLUSTER:-0}" != "1" ]]; then need+=(kind); fi
  if [[ "${BUILD_WITH:-docker}" == "cloudbuild" ]]; then need+=(gcloud); else need+=(docker); fi
  for t in "${need[@]}"; do
    if ! command -v "$t" >/dev/null 2>&1; then
      echo "MISSING: $t" >&2; missing=1
    fi
  done
  if [[ $missing == 1 ]]; then
    echo "Install on Windows: Docker Desktop (includes kubectl), then: winget install Kubernetes.kind Helm.Helm (gcloud: winget install Google.CloudSDK)" >&2
    exit 1
  fi
  if [[ "${BUILD_WITH:-docker}" != "cloudbuild" ]] && ! docker info >/dev/null 2>&1; then
    echo "Docker is not running. Start Docker Desktop and retry (or use BUILD_WITH=cloudbuild)." >&2
    exit 1
  fi
  # The RAM check only matters for the local kind setup (Docker Desktop VM hosts all nodes).
  if [[ "${USE_EXISTING_CLUSTER:-0}" != "1" ]] && command -v docker >/dev/null 2>&1; then
    local mem_gb
    mem_gb=$(( $(docker info --format '{{.MemTotal}}') / 1024 / 1024 / 1024 ))
    if (( mem_gb < 10 )); then
      echo "WARNING: Docker has only ${mem_gb} GB RAM; the platform needs ~10 GB+ (Docker Desktop -> Settings -> Resources / .wslconfig)." >&2
    fi
  fi
}
