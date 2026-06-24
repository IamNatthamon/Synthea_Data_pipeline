import requests

NESSIE_URL = "http://localhost:19120/api/v2"


def _get_branch_hash(branch_name: str) -> str:
    response = requests.get(f"{NESSIE_URL}/trees/{branch_name}")
    response.raise_for_status()
    return response.json()["reference"]["hash"]


def list_branches() -> list[dict]:
    response = requests.get(f"{NESSIE_URL}/trees")
    response.raise_for_status()
    return response.json()["references"]


def create_branch(new_branch: str, from_branch: str = "main") -> None:
    source_hash = _get_branch_hash(from_branch)

    # v2 API: name/type เป็น query params, body คือ source reference
    response = requests.post(
        f"{NESSIE_URL}/trees",
        params={"name": new_branch, "type": "BRANCH", "sourceRefName": from_branch},
        json={"type": "BRANCH", "name": from_branch, "hash": source_hash},
    )
    response.raise_for_status()


def merge_branch(source_branch: str, target_branch: str) -> None:
    source_hash = _get_branch_hash(source_branch)
    target_hash = _get_branch_hash(target_branch)

    response = requests.post(
        f"{NESSIE_URL}/trees/{target_branch}@{target_hash}/history/merge",
        json={
            "fromRefName": source_branch,
            "fromHash": source_hash,
        },
    )
    response.raise_for_status()


def setup_branches() -> None:
    existing = {b["name"] for b in list_branches()}

    for branch in ["dev", "qa", "prod"]:
        if branch not in existing:
            create_branch(branch, from_branch="main")
            print(f"  Created branch: {branch}")
        else:
            print(f"  Already exists: {branch}")


def run_promotion(source: str, target: str) -> None:
    print(f"\nMerging {source} → {target}")

    before_hash = _get_branch_hash(target)
    print(f"  {target} before: {before_hash[:16]}...")

    merge_branch(source_branch=source, target_branch=target)

    after_hash = _get_branch_hash(target)
    print(f"  {target} after : {after_hash[:16]}...")
    print(f"  Done.")


def print_branches() -> None:
    print("\n=== Current Branches ===")
    for branch in list_branches():
        print(f"  [{branch['type']}] {branch['name']} — {branch['hash'][:16]}...")


if __name__ == "__main__":
    print("=== Nessie Branch Setup ===\n")
    setup_branches()

    print_branches()

    run_promotion("dev", "qa")
    run_promotion("qa", "prod")

    print_branches()