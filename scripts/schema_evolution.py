import copy
import json
import urllib.request

REGISTRY = "http://localhost:8081"
SUBJECT = "fooddelivery.events.OrderPlaced"


def call(method, path, body=None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(f"{REGISTRY}{path}", data=data, method=method,
                                 headers={"Content-Type": "application/vnd.schemaregistry.v1+json"})
    with urllib.request.urlopen(req, timeout=10) as r:
        return json.loads(r.read())


def check(title, schema):
    result = call("POST", f"/compatibility/subjects/{SUBJECT}/versions/latest", {"schema": json.dumps(schema)})
    verdict = "COMPATIBLE" if result["is_compatible"] else "REJECTED"
    print(f"{verdict:>10}  {title}")


def main():
    print("subjects:", *call("GET", "/subjects"), sep="\n  ")
    print("\ncompatibility level:", call("GET", "/config")["compatibilityLevel"])
    latest = call("GET", f"/subjects/{SUBJECT}/versions/latest")
    current = json.loads(latest["schema"])
    print(f"{SUBJECT}: version {latest['version']}, id {latest['id']}, fields:",
          ", ".join(f["name"] for f in current["fields"]))

    print("\nwhat if the Order Service team changes the OrderPlaced contract?")
    optional = copy.deepcopy(current)
    optional["fields"].append({"name": "promoCode", "type": ["null", "string"], "default": None})
    check("add optional field promoCode with default null", optional)

    required = copy.deepcopy(current)
    required["fields"].append({"name": "tip", "type": "int"})
    check("add required field tip without default", required)

    removed = copy.deepcopy(current)
    removed["fields"] = [f for f in removed["fields"] if f["name"] != "comment"]
    check("remove field comment (it has a default)", removed)

    retyped = copy.deepcopy(current)
    for f in retyped["fields"]:
        if f["name"] == "total":
            f["type"] = "string"
    check("change type of total from int to string", retyped)


if __name__ == "__main__":
    main()
