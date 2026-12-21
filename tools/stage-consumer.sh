#!/usr/bin/env bash
# Packs the library and stages a dependent package from a directory holding
# hirsel.hdata.in and main.hirsel, as a dependent sees the packed archive.

stage_consumer() {
    local root=$1 fixture=$2 scratch=$3 packed digest
    packed=$(hirsel pack "$root" --output "$scratch/parquet.hpkg")
    read -r _ _ digest <<< "$packed"
    if [[ ! $digest =~ ^sha256:[0-9a-f]{64}$ ]]; then
        printf '%s\n' "$packed" >&2
        return 1
    fi
    sed "s/@PARQUET_ROOT@/$digest/" "$root/$fixture/hirsel.hdata.in" > "$scratch/hirsel.hdata"
    cp "$root/$fixture/main.hirsel" "$scratch/"
    hirsel lock "$scratch"
}
