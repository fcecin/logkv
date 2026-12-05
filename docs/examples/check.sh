#!/bin/bash
# check.sh: compile and run each example of the docs, and check the docs pages.
#
#   ./check.sh          Check. Each example must print its .expected file, and
#                       each include block in the HTML must be the file it names.
#   ./check.sh --write  Write each .expected file from a run of its example, and
#                       write each include block of the HTML from its file.
#
# An include block in a page is:
#   <!-- include: examples/NAME -->
#   ...the escaped text of docs/examples/NAME...
#   <!-- /include -->
# An example with the line "// docs-check: posix-only" does not run on Windows.
set -u
here="$(cd "$(dirname "$0")" && pwd)"
docs="$(dirname "$here")"
root="$(dirname "$docs")"
mode="${1:-check}"

lib=$(find "$root/build/release" -name libcrc32c.a 2>/dev/null | head -n 1)
if [ -z "$lib" ]; then
  (cd "$root" && ./build.sh) >/dev/null || { echo "FAIL: build.sh"; exit 1; }
  lib=$(find "$root/build/release" -name libcrc32c.a | head -n 1)
fi
crcinc="$root/build/release/_deps/crc32c-src/include"
windows=false
case "$(uname -s)" in MINGW*|MSYS*|CYGWIN*) windows=true ;; esac

work="$root/build/docs-examples"
rm -rf "$work"; mkdir -p "$work"
failed=0

for src in "$here"/*.cpp; do
  name=$(basename "$src" .cpp)
  if $windows && grep -q "docs-check: posix-only" "$src"; then
    echo "SKIP: $name (POSIX only)"
    continue
  fi
  mkdir -p "$work/$name"
  if ! g++ -std=c++20 -Wall -Wextra -Werror -I "$root/include" -I "$crcinc" \
      -o "$work/$name/$name" "$src" "$lib" -pthread 2> "$work/$name/compile.txt"; then
    echo "FAIL: $name does not compile"; cat "$work/$name/compile.txt"; failed=1; continue
  fi
  if ! (cd "$work/$name" && "./$name" > out.txt 2> err.txt); then
    echo "FAIL: $name exits with an error"; cat "$work/$name/err.txt"; failed=1; continue
  fi
  if [ "$mode" = "--write" ]; then
    cp "$work/$name/out.txt" "$here/$name.expected"
  elif ! diff -u "$here/$name.expected" "$work/$name/out.txt"; then
    echo "FAIL: $name prints another text than $name.expected"; failed=1; continue
  fi
  echo "PASS: $name"
done

# The CMake example: a project that uses logkv with add_subdirectory().
if command -v cmake >/dev/null; then
  cm="$work/cmake"
  if cmake -S "$here/cmake" -B "$cm" -DLOGKV_DIR="$root" > "$cm.log" 2>&1 &&
     cmake --build "$cm" >> "$cm.log" 2>&1 &&
     app=$(find "$cm" -maxdepth 2 -type f \( -name app -o -name app.exe \) | head -n 1) &&
     (cd "$cm" && "$app" > out.txt 2>&1); then
    if [ "$mode" = "--write" ]; then
      cp "$cm/out.txt" "$here/cmake/expected"
      echo "PASS: cmake"
    elif diff -u "$here/cmake/expected" "$cm/out.txt"; then
      echo "PASS: cmake"
    else
      echo "FAIL: cmake prints another text than cmake/expected"; failed=1
    fi
  else
    echo "FAIL: cmake example"; tail -n 30 "$cm.log"; failed=1
  fi
else
  echo "SKIP: cmake (no cmake command)"
fi

# Write each include block of a page from its file, to stdout.
expand() {
  awk -v dir="$docs" '
    function esc(s) { gsub(/&/, "\\&amp;", s); gsub(/</, "\\&lt;", s); gsub(/>/, "\\&gt;", s); return s }
    /<!-- include: [^ ]+ -->/ {
      print
      match($0, /include: [^ ]+/); f = substr($0, RSTART + 9, RLENGTH - 9)
      printf "<pre><code>"
      first = 1
      while ((getline line < (dir "/" f)) > 0) { if (!first) printf "\n"; printf "%s", esc(line); first = 0 }
      close(dir "/" f)
      print "</code></pre>"
      skip = 1; next
    }
    /<!-- \/include -->/ { skip = 0 }
    !skip { print }
  ' "$1"
}

while IFS= read -r page; do
  if [ "$mode" = "--write" ]; then
    expand "$page" > "$page.new" && mv "$page.new" "$page"
  elif ! expand "$page" | diff -u "$page" - > "$work/page.diff"; then
    echo "FAIL: ${page#$docs/} has an include block that is not its file"
    head -n 20 "$work/page.diff"; failed=1
  fi
done < <(grep -rl --include='*.html' '<!-- include: ' "$docs")

# Each link to a page of the docs must name a file that exists, and an id
# that the file has.
while IFS= read -r page; do
  dir=$(dirname "$page")
  for href in $(grep -o 'href="[^"]*"' "$page" | sed 's/^href="//; s/"$//' | grep -v '^[a-z]*:'); do
    file="${href%%#*}"; anchor=""
    [ "$file" != "$href" ] && anchor="${href#*#}"
    target="$page"; [ -n "$file" ] && target="$dir/$file"
    if [ ! -f "$target" ]; then
      echo "FAIL: ${page#$docs/} links to $href, and the file is not there"; failed=1
    elif [ -n "$anchor" ] && ! grep -q "id=\"$anchor\"" "$target"; then
      echo "FAIL: ${page#$docs/} links to $href, and the page has no such id"; failed=1
    fi
  done
done < <(find "$docs" -name '*.html')

[ $failed -eq 0 ] && echo "DOCS CHECK PASS" || echo "DOCS CHECK FAIL"
exit $failed
