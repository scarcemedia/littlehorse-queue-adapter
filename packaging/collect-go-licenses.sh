#!/usr/bin/env bash
set -euo pipefail
export LC_ALL=C

manifest=$1
destination=$2

packages=$(go list -mod=readonly -deps -f '{{with .Module}}{{if not .Main}}{{.Path}} {{.Version}} {{.Dir}} {{$.ImportPath}}{{if .Replace}} replaced{{end}}{{end}}{{end}}' .)
# Only sdk-go is reviewed in the mixed-license LittleHorse module.
awk 'NF && (NF != 4 || ($1 == "github.com/littlehorse-enterprises/littlehorse" && index($4, $1 "/sdk-go/") != 1)) {
    print "Unreviewed Go dependency: " $0 > "/dev/stderr"
    invalid = 1
} END {exit invalid}' <<< "$packages"

go_version=$(go env GOVERSION)
go_root=$(go env GOROOT)
modules=$({ printf 'go %s %s\n' "$go_version" "$go_root"; awk 'NF {print $1, $2, $3}' <<< "$packages"; } | sort -u)
reviewed=$(awk 'NF && $1 !~ /^#/ {
    if (NF < 3) {print "Missing notice paths: " $0 > "/dev/stderr"; exit 1}
    print $1, $2
}' "$manifest" | sort -u)
diff -u --label 'reviewed licenses' --label 'built dependencies' \
    <(printf '%s\n' "$reviewed") <(awk '{print $1, $2}' <<< "$modules")

while read -r module version files || [[ -n $module ]]; do
    case $module in ''|\#*) continue ;; esac
    directory=$(awk -v module="$module" '$1 == module {print $3}' <<< "$modules")
    for file in $files; do
        install -D -m 0644 -- "$directory/$file" "$destination/$module@$version/$file"
    done
done < "$manifest"
