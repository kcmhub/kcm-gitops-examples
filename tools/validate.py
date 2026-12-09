#!/usr/bin/env python3
"""Offline checks of the KCM declarations of this repository.

Each top level folder is one GitOps source. The script reads every .yaml, .yml and .json file
below it with the same document rules as KCM (several documents per file, a list, or an object
with an "items" list) and checks:

- apiVersion, kind and metadata.name, and that a name is declared once per kind and source;
- the fields each kind needs, and the values KCM accepts for its enumerations;
- that secrets are file references only ({file: name}), never values;
- that no IP address and no long dash appears in the files.

It never connects to KCM or Kafka. KCM itself checks the rest (rights, edition, existing objects)
in the preview of the repository.

Usage: python tools/validate.py [folder ...]
"""

import ipaddress
import re
import sys
from pathlib import Path

import yaml

API_VERSION = "kcm.kcmhub.io/v1"
NAME = re.compile(r"^[A-Za-z0-9._@:-]{1,255}$")
SECRET_FILE = re.compile(r"^[A-Za-z0-9._-]{1,255}$")
IPV4 = re.compile(r"(?<![\w.])(\d{1,3}(?:\.\d{1,3}){3})(?![\w.])")
SECRET_WORDS = re.compile(r"(password|passwd|secret|token|credential|jaas|private|keystore\.key|api\.key)", re.I)
SKIPPED_FOLDERS = {".git", ".github", "tools"}

KINDS = {
    "RoleGroup", "ServiceAccount", "RoleBinding",
    "KcmGroup", "KafkaCluster", "KafkaConnect", "SchemaRegistry", "KsqlEndpoint", "Topic", "TopicMetadata",
}
CLUSTER_CHILDREN = {"KafkaConnect", "SchemaRegistry", "KsqlEndpoint", "Topic", "TopicMetadata"}
ENUMS = {
    ("classification", "dataSensitivity"): {"PUBLIC", "INTERNAL", "CONFIDENTIAL", "RESTRICTED"},
    ("sla", "criticality"): {"LOW", "MEDIUM", "HIGH", "MISSION_CRITICAL"},
    ("lifecycle", "stage"): {"DRAFT", "ACTIVE", "DEPRECATED", "TO_BE_DELETED"},
    ("contract", "messageFormat"): {"AVRO", "PROTOBUF", "JSON", "JSON_SCHEMA", "STRING", "MIXED"},
}
TOPIC_OPERATIONS = {"READ", "WRITE", "CREATE", "DELETE", "ALTER", "DESCRIBE", "ALL"}
GROUP_OPERATIONS = {"DESCRIBE", "DELETE", "RESET_OFFSETS", "ALL"}
SUBJECT_OPERATIONS = {"DESCRIBE", "CREATE", "DELETE", "ALTER", "ALL"}
CONNECTOR_OPERATIONS = {"DESCRIBE", "UPSERT", "DELETE", "CONTROL", "ALL"}


class StrictLoader(yaml.SafeLoader):
    """Safe loader that refuses a key given twice, as KCM does."""


def _mapping(loader, node, deep=False):
    keys = set()
    for key_node, _ in node.value:
        key = loader.construct_object(key_node, deep=deep)
        if key in keys:
            raise yaml.constructor.ConstructorError(None, None, f"key '{key}' is given twice", key_node.start_mark)
        keys.add(key)
    return loader.construct_mapping(node, deep=deep)


StrictLoader.add_constructor(yaml.resolver.BaseResolver.DEFAULT_MAPPING_TAG, _mapping)


def documents(text):
    """The KCM documents of a file, flattened like KCM does."""
    for node in yaml.load_all(text, Loader=StrictLoader):
        if node is None:
            continue
        if isinstance(node, list):
            yield from node
        elif isinstance(node, dict) and isinstance(node.get("items"), list):
            yield from node["items"]
        else:
            yield node


def has(spec, field):
    return spec.get(field) not in (None, "")


def one_of(spec, a, b, errors):
    if has(spec, a) == has(spec, b):
        errors.append(f"declare exactly one of spec.{a} and spec.{b}")


def required(spec, field, errors):
    if not has(spec, field):
        errors.append(f"spec.{field} is required")


def positive_int(spec, field, errors, needed=True):
    value = spec.get(field)
    if value is None:
        if needed:
            errors.append(f"spec.{field} is required")
        return
    if isinstance(value, bool) or not isinstance(value, int) or value < 1:
        errors.append(f"spec.{field} is a positive integer")


def scalar_map(spec, field, errors):
    value = spec.get(field)
    if value is None:
        return {}
    if not isinstance(value, dict) or any(isinstance(v, (dict, list)) for v in value.values()):
        errors.append(f"spec.{field} is a map of plain values")
        return {}
    return value


def check_secrets(node, path, errors):
    """A secret is {file: name}; any other value under a secret-like key is refused."""
    if isinstance(node, dict):
        for key, value in node.items():
            here = f"{path}.{key}"
            if key.endswith("From"):
                if not (isinstance(value, dict) and set(value) == {"file"} and isinstance(value["file"], str)
                        and SECRET_FILE.match(value["file"])):
                    errors.append(f"{here} is a file reference: {{ file: <name> }} (a plain file name)")
            elif key == "otherConfigs" and isinstance(value, dict):
                for config in value:
                    if SECRET_WORDS.search(str(config)):
                        errors.append(f"{here}.{config} looks like a secret: KCM refuses it, use a *From reference")
            elif SECRET_WORDS.search(str(key)) and not isinstance(value, (dict, list, bool)):
                errors.append(f"{here} holds a value: secrets are declared as {key}From: {{ file: <name> }}")
            else:
                check_secrets(value, here, errors)
    elif isinstance(node, list):
        for i, item in enumerate(node):
            check_secrets(item, f"{path}[{i}]", errors)


def check_role_binding(spec, errors):
    subject = spec.get("subject")
    if not isinstance(subject, dict) or subject.get("kind") not in {"User", "ServiceAccount", "RoleGroup"} \
            or not subject.get("name"):
        errors.append("spec.subject is { kind: User|ServiceAccount|RoleGroup, name: <name> }")
    scope = spec.get("scope")
    if not isinstance(scope, str) or not scope.startswith("/groups/"):
        errors.append("spec.scope is a path that starts with /groups/")
        return
    if has(spec, "role") == has(spec, "operations"):
        errors.append("declare exactly one of spec.role and spec.operations")
    if has(spec, "role") and str(spec["role"]).lower() not in {"viewer", "editor", "admin"}:
        errors.append("spec.role is viewer, editor or admin")
    if has(spec, "operations"):
        operations = spec["operations"]
        allowed = TOPIC_OPERATIONS if "/topics/" in scope else GROUP_OPERATIONS if "/consumer-groups/" in scope \
            else SUBJECT_OPERATIONS if "/subjects/" in scope else CONNECTOR_OPERATIONS if "/connectors/" in scope \
            else None
        if allowed is None:
            errors.append("spec.operations need a topics, consumer-groups, subjects or connectors scope")
        elif not isinstance(operations, list) or not operations \
                or any(str(o).upper() not in allowed for o in operations):
            errors.append(f"spec.operations are among {', '.join(sorted(allowed))}")
    if has(spec, "patternType") and str(spec["patternType"]).upper() not in {"LITERAL", "PREFIXED"}:
        errors.append("spec.patternType is LITERAL or PREFIXED")


def check_spec(kind, spec, errors):
    if kind in CLUSTER_CHILDREN:
        one_of(spec, "cluster", "clusterUid", errors)
        if has(spec, "cluster") and not re.match(r"^/groups/[^/]+/clusters/[^/]+$", str(spec["cluster"])):
            errors.append("spec.cluster is /groups/<group>/clusters/<cluster> (spaces as %20, slashes as %2F)")
    if has(spec, "deletionPolicy") and str(spec["deletionPolicy"]).lower() not in {"retain", "delete"}:
        errors.append("spec.deletionPolicy is Retain or Delete")
    if kind == "RoleGroup":
        members = spec.get("members", [])
        if not isinstance(members, list) or not all(isinstance(m, str) for m in members):
            errors.append("spec.members is a list of KCM user names")
    elif kind == "RoleBinding":
        check_role_binding(spec, errors)
    elif kind == "KafkaCluster":
        one_of(spec, "group", "environmentUid", errors)
        required(spec, "bootstrapServers", errors)
        scalar_map(spec, "otherConfigs", errors)
    elif kind in {"SchemaRegistry", "KafkaConnect"}:
        required(spec, "url", errors)
    elif kind == "KsqlEndpoint":
        required(spec, "baseUrl", errors)
        if has(spec, "authType") and spec["authType"] not in {"NONE", "BASIC", "BEARER", "SSL"}:
            errors.append("spec.authType is NONE, BASIC, BEARER or SSL")
    elif kind == "Topic":
        positive_int(spec, "partitions", errors)
        positive_int(spec, "replicationFactor", errors)
        scalar_map(spec, "configs", errors)
    elif kind == "TopicMetadata":
        if not isinstance(spec.get("classification"), dict):
            errors.append("spec.classification is required")
        for (section, field), allowed in ENUMS.items():
            value = (spec.get(section) or {}).get(field) if isinstance(spec.get(section), dict) else None
            if value is not None and value not in allowed:
                errors.append(f"spec.{section}.{field} is one of {', '.join(sorted(allowed))}")
    check_secrets(spec, "spec", errors)


def check_text(text, errors):
    for line_number, line in enumerate(text.splitlines(), 1):
        if chr(0x2014) in line or chr(0x2013) in line:
            errors.append(f"line {line_number}: long dash, use a colon, a comma or parentheses")
        for candidate in IPV4.findall(line):
            try:
                ipaddress.IPv4Address(candidate)
            except ValueError:
                continue
            errors.append(f"line {line_number}: IP address {candidate}, use a host name of example.com")


def check_folder(folder):
    problems = 0
    names = {}
    files = sorted(p for p in folder.rglob("*") if p.is_file() and p.suffix.lower() in {".yaml", ".yml", ".json"})
    if not files:
        print(f"{folder.name}/: no declaration file")
        return 1
    count = 0
    for path in files:
        errors = []
        try:
            text = path.read_bytes().decode("utf-8")
        except UnicodeDecodeError:
            print(f"{path.as_posix()}: not a UTF-8 text file")
            problems += 1
            continue
        check_text(text, errors)
        try:
            docs = list(documents(text))
        except yaml.YAMLError as e:
            print(f"{path.as_posix()}: unreadable YAML or JSON: {e}")
            problems += 1
            continue
        for index, doc in enumerate(docs, 1):
            where = f"document {index}"
            if not isinstance(doc, dict):
                errors.append(f"{where}: not an object")
                continue
            kind = doc.get("kind")
            name = (doc.get("metadata") or {}).get("name") if isinstance(doc.get("metadata"), dict) else None
            if doc.get("apiVersion") != API_VERSION:
                errors.append(f"{where}: apiVersion is {API_VERSION}")
            if kind not in KINDS:
                errors.append(f"{where}: unknown kind '{kind}'")
                continue
            if not isinstance(name, str) or not NAME.match(name):
                errors.append(f"{where}: {kind} needs a metadata.name of letters, digits and ._@:- only")
                continue
            where = f"{kind} {name}"
            if (kind, name) in names:
                errors.append(f"{where}: already declared in {names[(kind, name)]}")
            names[(kind, name)] = path.as_posix()
            spec = doc.get("spec")
            if not isinstance(spec, dict):
                errors.append(f"{where}: spec is required")
                continue
            spec_errors = []
            check_spec(kind, spec, spec_errors)
            errors.extend(f"{where}: {e}" for e in spec_errors)
            count += 1
        for error in errors:
            print(f"{path.as_posix()}: {error}")
        problems += len(errors)
    print(f"{folder.name}/: {len(files)} file(s), {count} valid document(s), {problems} problem(s)")
    return problems


def main(argv):
    root = Path(__file__).resolve().parent.parent
    folders = [Path(a) for a in argv] if argv else sorted(
        p for p in root.iterdir() if p.is_dir() and p.name not in SKIPPED_FOLDERS and not p.name.startswith("."))
    problems = sum(check_folder(f) for f in folders)
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
