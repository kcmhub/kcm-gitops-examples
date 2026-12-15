#!/usr/bin/env python3
"""Offline checks of the KCM declarations of this repository.

Each top level folder is one attached folder of KCM (2.0.0 and later). A folder that a
GitOpsBinding of this repository declares is a cluster folder (topics of one Kafka cluster); every
other folder is attached to the Platform. The script reads every .yaml, .yml and .json file below
a folder with the same document rules as KCM (several documents per file, a list, or an object
with an "items" list) and checks:

- apiVersion, kind and metadata.name, and that a name is declared once per kind and folder;
- the kinds of each folder: Topic and TopicMetadata in a cluster folder only, within the kinds of
  its GitOpsBinding; the other kinds, GitOpsBinding included, in a Platform folder only;
- in a cluster folder, files that never name the cluster, and topics named by a valid Kafka name
  within the topicPrefixes of the folder;
- the GitOpsBinding declarations: an existing folder of this repository, one cluster, the fields
  and values KCM accepts (syncMode Off, Detect, Approval or Auto, the service account of the
  Approval and Auto modes), and no two folders sharing topics of one cluster;
- the TrustCertificate declarations: one public PEM certificate, inline, no private key;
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
# the name under which this repository is registered in KCM, as the GitOpsBinding declarations say
REPOSITORY = "kcm-gitops-examples"
KAFKA_TOPIC = re.compile(r"^[A-Za-z0-9._-]{1,249}$")
CLUSTER_PATH = re.compile(r"^/groups/[^/]+/clusters/[^/]+$")
DURATION = re.compile(r"^\d+[smhd]?$")

CLUSTER_KINDS = {"Topic", "TopicMetadata"}
PLATFORM_KINDS = {
    "RoleGroup", "ServiceAccount", "RoleBinding",
    "KcmGroup", "KafkaCluster", "KafkaConnect", "SchemaRegistry", "KsqlEndpoint", "GitOpsBinding",
    "TrustCertificate",
}
KINDS = CLUSTER_KINDS | PLATFORM_KINDS
CLUSTER_CHILDREN = {"KafkaConnect", "SchemaRegistry", "KsqlEndpoint"}
BINDING_FIELDS = {"repository", "branch", "path", "cluster", "clusterUid", "kinds", "topicPrefixes", "iacSource",
                  "syncMode", "runAs", "pollInterval", "writers", "description", "onRemove"}
SYNC_MODES = {"off", "detect", "approval", "auto"}
BINDING_REFUSED = {"paused": "is an operation of KCM, never declared",
                   "adoptExistingSource": "is refused: a declaration never takes over a source",
                   "name": "is metadata.name"}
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
    if isinstance(subject, dict) and subject.get("kind") == "RoleGroup" and has(spec, "operations") \
            and (has(spec, "description") or has(spec, "status")):
        errors.append("the grants of a role group have no spec.description or spec.status (KCM refuses them)")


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
    elif kind == "GitOpsBinding":
        check_binding(spec, errors)
    elif kind == "TrustCertificate":
        check_trust_certificate(spec, errors)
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


def string_list(spec, field, errors):
    value = spec.get(field)
    if value is None:
        return []
    if not isinstance(value, list) or not all(isinstance(v, str) and v for v in value):
        errors.append(f"spec.{field} is a list of names")
        return []
    return value


def check_binding(spec, errors):
    for field, reason in BINDING_REFUSED.items():
        if field in spec:
            errors.append(f"spec.{field} {reason}")
    for field in sorted(set(spec) - BINDING_FIELDS - set(BINDING_REFUSED)):
        errors.append(f"spec.{field} is not a field of GitOpsBinding")
    required(spec, "repository", errors)
    one_of(spec, "cluster", "clusterUid", errors)
    if has(spec, "cluster") and not CLUSTER_PATH.match(str(spec["cluster"])):
        errors.append("spec.cluster is /groups/<group>/clusters/<cluster> (spaces as %20, slashes as %2F)")
    kinds = string_list(spec, "kinds", errors)
    if any(k not in CLUSTER_KINDS for k in kinds):
        errors.append("spec.kinds are among Topic and TopicMetadata")
    for prefix in string_list(spec, "topicPrefixes", errors):
        if not KAFKA_TOPIC.match(prefix):
            errors.append(f"spec.topicPrefixes: '{prefix}' is not the start of a Kafka topic name")
    string_list(spec, "writers", errors)
    # YAML 1.1 reads an unquoted Off as false, as KCM does
    mode = spec.get("syncMode")
    if mode is not False and has(spec, "syncMode") and str(mode).lower() not in SYNC_MODES:
        errors.append("spec.syncMode is Off, Detect, Approval or Auto")
    if str(mode).lower() in {"approval", "auto"}:
        # the service account KCM plans and applies as; a global ADMIN names it, the Team edition is needed
        if not has(spec, "runAs"):
            errors.append("spec.runAs is required when syncMode is Approval or Auto: the service account KCM applies as")
    if has(spec, "runAs") and (not isinstance(spec["runAs"], str) or not NAME.match(spec["runAs"])):
        errors.append("spec.runAs is the name of a service account")
    if has(spec, "onRemove") and str(spec["onRemove"]).lower() not in {"unmanage", "keep"}:
        errors.append("spec.onRemove is Unmanage or Keep (Prune is refused)")
    if has(spec, "pollInterval") and not DURATION.match(str(spec["pollInterval"])):
        errors.append("spec.pollInterval is a duration such as 30s, 5m or 1h")
    if has(spec, "iacSource") and not str(spec["iacSource"]).startswith("git:"):
        errors.append("spec.iacSource starts with git:")


def check_trust_certificate(spec, errors):
    """One public PEM certificate, inline: never a private key, never several certificates."""
    pem = spec.get("certificate")
    if not isinstance(pem, str) or not pem.strip():
        errors.append("spec.certificate is required: one PEM certificate, inline")
        return
    if "PRIVATE KEY" in pem:
        errors.append("spec.certificate holds a private key: only a public certificate goes in the repository")
    if pem.count("-----BEGIN CERTIFICATE-----") != 1 or pem.count("-----END CERTIFICATE-----") != 1:
        errors.append("spec.certificate holds exactly one PEM certificate")
    if "certificateFrom" in spec:
        errors.append("spec.certificateFrom is refused: the certificate is inline")
    if "enabled" in spec and not isinstance(spec["enabled"], bool):
        errors.append("spec.enabled is true or false")


def topic_of(kind, name, spec):
    """The Kafka name of a topic in a cluster folder: spec.name (Topic) or spec.topic, else metadata.name."""
    field = "name" if kind == "Topic" else "topic"
    return spec.get(field) if has(spec, field) else name


def check_cluster_document(kind, name, spec, binding, topics, path, errors):
    allowed = set(binding["spec"].get("kinds") or CLUSTER_KINDS)
    if kind not in allowed:
        errors.append(f"{kind} is not among the kinds of the folder ({', '.join(sorted(allowed))})")
        return
    if has(spec, "cluster") or has(spec, "clusterUid"):
        errors.append("remove spec.cluster: the folder is attached to its cluster, its files never name it")
    topic = topic_of(kind, name, spec)
    if not isinstance(topic, str) or not KAFKA_TOPIC.match(topic) or topic.startswith("__"):
        errors.append(f"'{topic}' is not a valid Kafka topic name")
        return
    prefixes = binding["spec"].get("topicPrefixes") or []
    if prefixes and not any(topic.startswith(p) for p in prefixes):
        errors.append(f"topic {topic} is outside the prefixes of the folder ({', '.join(prefixes)})")
    if (kind, topic) in topics:
        errors.append(f"topic {topic} is already declared in {topics[(kind, topic)]}")
    topics[(kind, topic)] = path


def check_bindings(bindings, folders):
    """The declared folders: an existing top level folder, and no two folders sharing topics of one cluster."""
    problems = 0
    existing = {f.name for f in folders}
    by_path = {}
    for binding in bindings:
        spec, where = binding["spec"], f"{binding['file']}: GitOpsBinding {binding['name']}"
        if spec.get("repository") != REPOSITORY:
            continue
        path = str(spec.get("path") or "").strip("/")
        if path not in existing:
            print(f"{where}: spec.path '{path}' is not a top level folder of this repository")
            problems += 1
        elif path in by_path:
            print(f"{where}: the folder {path} is already declared by GitOpsBinding {by_path[path]['name']}")
            problems += 1
        else:
            by_path[path] = binding
    declared = list(by_path.values())
    for i, a in enumerate(declared):
        for b in declared[i + 1:]:
            target_a = a["spec"].get("cluster") or a["spec"].get("clusterUid")
            target_b = b["spec"].get("cluster") or b["spec"].get("clusterUid")
            kinds_a = set(a["spec"].get("kinds") or CLUSTER_KINDS)
            kinds_b = set(b["spec"].get("kinds") or CLUSTER_KINDS)
            if target_a != target_b or not kinds_a & kinds_b:
                continue
            pa, pb = a["spec"].get("topicPrefixes") or [""], b["spec"].get("topicPrefixes") or [""]
            if any(x.startswith(y) or y.startswith(x) for x in pa for y in pb):
                print(f"{a['file']}: GitOpsBinding {a['name']} and {b['name']} share topics of {target_a}: "
                      "give them disjoint topicPrefixes")
                problems += 1
    return by_path, problems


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


def read_folder(folder):
    """The documents of a folder: [(path, index, document)], and the problems of reading it."""
    problems = 0
    found = []
    files = sorted(p for p in folder.rglob("*") if p.is_file() and p.suffix.lower() in {".yaml", ".yml", ".json"})
    if not files:
        print(f"{folder.name}/: no declaration file")
        return [], 0, 1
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
        for error in errors:
            print(f"{path.as_posix()}: {error}")
        problems += len(errors)
        found.extend((path, index, doc) for index, doc in enumerate(docs, 1))
    return found, len(files), problems


def bindings_of(read):
    """The GitOpsBinding declarations of every folder, read before the folders are checked."""
    bindings = []
    for folder, (docs, _, _) in read.items():
        for path, _, doc in docs:
            if isinstance(doc, dict) and doc.get("kind") == "GitOpsBinding" and isinstance(doc.get("spec"), dict):
                name = (doc.get("metadata") or {}).get("name") if isinstance(doc.get("metadata"), dict) else None
                bindings.append({"name": name, "spec": doc["spec"], "file": path.as_posix(), "folder": folder.name})
    return bindings


def check_folder(folder, docs, file_count, binding):
    problems = 0
    names = {}
    topics = {}
    count = 0
    for path, index, doc in docs:
        errors = []
        where = f"document {index}"
        if not isinstance(doc, dict):
            errors.append(f"{where}: not an object")
        else:
            kind = doc.get("kind")
            name = (doc.get("metadata") or {}).get("name") if isinstance(doc.get("metadata"), dict) else None
            spec = doc.get("spec")
            if doc.get("apiVersion") != API_VERSION:
                errors.append(f"{where}: apiVersion is {API_VERSION}")
            if kind not in KINDS:
                errors.append(f"{where}: unknown kind '{kind}'")
            elif not isinstance(name, str) or not NAME.match(name):
                errors.append(f"{where}: {kind} needs a metadata.name of letters, digits and ._@:- only")
            elif not isinstance(spec, dict):
                errors.append(f"{kind} {name}: spec is required")
            else:
                where = f"{kind} {name}"
                if (kind, name) in names:
                    errors.append(f"{where}: already declared in {names[(kind, name)]}")
                names[(kind, name)] = path.as_posix()
                spec_errors = []
                if binding is not None:
                    if kind in CLUSTER_KINDS:
                        check_cluster_document(kind, name, spec, binding, topics, path.as_posix(), spec_errors)
                    else:
                        spec_errors.append(f"{kind} is a Platform kind: a cluster folder declares Topic and TopicMetadata only")
                elif kind in CLUSTER_KINDS:
                    spec_errors.append("topics go in a cluster folder: declare the folder with a GitOpsBinding")
                if not spec_errors:
                    check_spec(kind, spec, spec_errors)
                errors.extend(f"{where}: {e}" for e in spec_errors)
                count += 1 if not spec_errors else 0
        for error in errors:
            print(f"{path.as_posix()}: {error}")
        problems += len(errors)
    role = "Platform" if binding is None else f"cluster {binding['spec'].get('cluster') or binding['spec'].get('clusterUid')}"
    print(f"{folder.name}/ ({role}): {file_count} file(s), {count} valid document(s), {problems} problem(s)")
    return problems


def main(argv):
    root = Path(__file__).resolve().parent.parent
    folders = [Path(a) for a in argv] if argv else sorted(
        p for p in root.iterdir() if p.is_dir() and p.name not in SKIPPED_FOLDERS and not p.name.startswith("."))
    read = {f: read_folder(f) for f in folders}
    every = sorted(p for p in root.iterdir() if p.is_dir() and p.name not in SKIPPED_FOLDERS and not p.name.startswith("."))
    declared, problems = check_bindings(bindings_of(read), every)
    for folder, (docs, file_count, read_problems) in read.items():
        problems += read_problems
        if docs:
            problems += check_folder(folder, docs, file_count, declared.get(folder.name))
    return 1 if problems else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
