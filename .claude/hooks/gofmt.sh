#!/usr/bin/env bash
# PostToolUse: форматирует изменённый Go-файл. Синтаксическую ошибку возвращает агенту.
f=$(jq -r '.tool_input.file_path // empty')
[[ "$f" == *.go && -f "$f" ]] || exit 0
if ! err=$(gofmt -w "$f" 2>&1); then
  echo "gofmt: $err" >&2
  exit 2
fi
