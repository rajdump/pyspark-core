#!/usr/bin/env bash
# Publish learner files from this author workspace to the student GitHub repo.
# Never run `git init` in the author workspace.
set -euo pipefail

AUTHOR_ROOT="$(cd "$(dirname "$0")/.." && pwd)"
STUDENT_REMOTE="${STUDENT_REMOTE:-https://github.com/rajdump/pyspark-on-azure-databricks-academy-students.git}"
STAGING="${STAGING:-$(mktemp -d /tmp/pyspark-students-XXXXXX)}"

cleanup() {
  if [[ "${KEEP_STAGING:-}" != "1" ]]; then
    rm -rf "$STAGING"
  fi
}
trap cleanup EXIT

if [[ -d "$STAGING/.git" ]]; then
  git -C "$STAGING" fetch origin
  git -C "$STAGING" checkout main
  git -C "$STAGING" pull --ff-only origin main || true
else
  mkdir -p "$STAGING"
  if git clone "$STUDENT_REMOTE" "$STAGING" 2>/dev/null; then
    :
  else
    git -C "$STAGING" init
    git -C "$STAGING" checkout -B main
    git -C "$STAGING" remote add origin "$STUDENT_REMOTE"
  fi
fi

# Wipe published tree except .git, then copy the allowlist.
find "$STAGING" -mindepth 1 -maxdepth 1 ! -name .git -exec rm -rf {} +

mkdir -p "$STAGING/docs/data" "$STAGING/data/raw" "$STAGING/data/lab"
rsync -a "$AUTHOR_ROOT/docs/data/" "$STAGING/docs/data/"
rsync -a "$AUTHOR_ROOT/data/raw/" "$STAGING/data/raw/"
: >"$STAGING/data/lab/.gitkeep"
cp "$AUTHOR_ROOT/.gitignore" "$STAGING/.gitignore"
cp "$AUTHOR_ROOT/COURSE_MODULES.md" "$STAGING/COURSE_MODULES.md"
cp "$AUTHOR_ROOT/LICENSE" "$STAGING/LICENSE"

awk '/^## For course authors$/ { exit } { print }' "$AUTHOR_ROOT/README.md" \
  >"$STAGING/README.md"
cat >>"$STAGING/README.md" <<'EOF'

## This repository

This is the learner GitHub repository. In Azure Databricks, create a Git
folder that points here — not at the author/maintainer repository.

The course is authored in [Cursor](https://cursor.com). You do not need Cursor
installed to complete the labs.

`data/lab/fare_dv_lab.parquet` (~300 MB) is not stored in Git. Your instructor
will share a download link before Module 11 notebook **00**. Place the file at
`data/lab/fare_dv_lab.parquet`.

See [`LICENSE`](LICENSE). Use is limited to personal learning.
EOF

shopt -s nullglob
mkdir -p "$STAGING/modules"
for dir in "$AUTHOR_ROOT"/modules/[0-9][0-9]-*; do
  name="$(basename "$dir")"
  mkdir -p "$STAGING/modules/$name"
  rsync -a --delete \
    --include='README.md' \
    --include='*.py' \
    --exclude='*' \
    "$dir/" "$STAGING/modules/$name/"
done

git -C "$STAGING" add -A
if git -C "$STAGING" diff --cached --quiet; then
  echo "No student-repo changes to publish."
  exit 0
fi

sha="$(git -C "$AUTHOR_ROOT" rev-parse --short HEAD)"
git -C "$STAGING" commit -m "Publish learner materials from academy ${sha}"
git -C "$STAGING" branch -M main
if ! git -C "$STAGING" remote get-url origin >/dev/null 2>&1; then
  git -C "$STAGING" remote add origin "$STUDENT_REMOTE"
fi
git -C "$STAGING" push -u origin main
echo "Published to $STUDENT_REMOTE"
