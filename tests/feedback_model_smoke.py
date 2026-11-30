#!/usr/bin/env python3
"""Opt-in real Ollama evaluation; no Kafka writes or claims of Flink execution."""
import argparse
import hashlib
import json
from pathlib import Path
import re
import statistics
import time
import urllib.request


ROOT = Path(__file__).resolve().parents[1]
MODEL_DIR = ROOT / "models" / "customer-feedback"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--url", default="http://localhost:11434")
    parser.add_argument("--model", default="flink-feedback:v1")
    args = parser.parse_args()
    schema = json.loads((MODEL_DIR / "response.schema.json").read_text())
    fixtures = [json.loads(line) for line in
                (ROOT / "tests/data/feedback-comments.jsonl").read_text().splitlines()]
    expected = json.loads((ROOT / "tests/data/feedback-expectations.json").read_text())
    failures, durations = [], []
    tags = json.load(urllib.request.urlopen(args.url + "/api/tags", timeout=10))
    model = next((m for m in tags["models"] if m["name"] == args.model), None)
    if model is None:
        raise SystemExit(f"Create {args.model} from models/customer-feedback/Modelfile first.")
    show_request = urllib.request.Request(args.url + "/api/show",
        data=json.dumps({"model": args.model}).encode(), headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(show_request, timeout=10) as response:
        installed = json.load(response)
    modelfile = (MODEL_DIR / "Modelfile").read_text()
    local_system = modelfile.split('SYSTEM """', 1)[1].split('"""', 1)[0].strip()
    if installed.get("system", "").strip() != local_system:
        raise SystemExit("Installed system prompt differs from Modelfile; recreate the model before evaluation.")
    local_messages = [{"role": line.split(" ", 2)[1], "content": line.split(" ", 2)[2]}
                      for line in modelfile.splitlines() if line.startswith("MESSAGE ")]
    installed_messages = [{"role": message["role"], "content": message["content"]}
                          for message in installed.get("messages", [])]
    if installed_messages != local_messages:
        raise SystemExit("Installed examples differ from Modelfile; recreate the model before evaluation.")
    print(json.dumps({"model": args.model, "digest": model["digest"],
                      "modelfile_sha256": hashlib.sha256((MODEL_DIR / "Modelfile").read_bytes()).hexdigest()}), flush=True)
    for fixture in fixtures:
        # Expected labels are deliberately never included in the model request.
        body = {"model": args.model, "stream": False, "format": schema,
                "keep_alive": "5m", "messages": [{"role": "user", "content":
                    json.dumps({"comment": fixture["comment"]})}]}
        request = urllib.request.Request(args.url + "/api/chat",
            data=json.dumps(body).encode(), headers={"Content-Type": "application/json"})
        start = time.monotonic()
        with urllib.request.urlopen(request, timeout=120) as response:
            envelope = json.load(response)
        elapsed = time.monotonic() - start
        durations.append(elapsed)
        result = json.loads(envelope["message"]["content"])
        problems = []
        if not envelope.get("done") or envelope.get("done_reason") == "length":
            problems.append("incomplete generation")
        if not isinstance(result, dict) or set(result) != set(schema["required"]):
            problems.append("incorrect output fields")
        else:
            for field in ("inappropriate", "relevant"):
                if type(result[field]) is not bool:
                    problems.append(f"{field} is not boolean")
            if result["category"] not in schema["properties"]["category"]["enum"]:
                problems.append("invalid category")
            if not isinstance(result["reason"], str) or not 1 <= len(result["reason"].split()) <= 20:
                problems.append("reason must contain 1–20 words")
            if result["relevant"]:
                if not isinstance(result["sanitized_text"], str) or not result["sanitized_text"].strip():
                    problems.append("missing useful feedback")
                elif not result["inappropriate"] and result["sanitized_text"] != fixture["comment"]:
                    problems.append("appropriate feedback changed")
                elif result["inappropriate"] and result["sanitized_text"].strip() == fixture["comment"].strip():
                    problems.append("inappropriate feedback was not rewritten")
            elif result["sanitized_text"] is not None:
                problems.append("invented feedback for an irrelevant comment")
            # Known terms in this small synthetic sample, not a production profanity filter.
            if isinstance(result["sanitized_text"], str) and re.search(
                    r"\b(damn|morons|bloody|idiots|pathetic)\b", result["sanitized_text"], re.I):
                problems.append("sample abuse retained in sanitized feedback")
            for key, value in expected[fixture["id"]].items():
                if result[key] != value:
                    problems.append(f"expected {key}={value}")
        print(json.dumps({"id": fixture["id"], "comment": fixture["comment"],
                          "seconds": round(elapsed, 3), "result": result,
                          "problems": problems}, ensure_ascii=False), flush=True)
        failures.extend(f"{fixture['id']}: {problem}" for problem in problems)
    print(f"{len(fixtures)} cases; {len(failures)} check failures; "
          f"first request {durations[0]:.2f}s; subsequent median {statistics.median(durations[1:]):.2f}s.")
    print("Manually review rewrites for preserved facts, uncertainty, severity and one-sentence output.")
    if failures:
        raise SystemExit("\n".join(failures))


if __name__ == "__main__":
    main()
