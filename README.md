# KCM GitOps examples

Example declarations of [KCM (Kafka Cluster Manager)](https://kcmhub.io) as code, laid out to be read by
KCM GitOps (KCM 1.11.0 and later). Each top level folder is one GitOps source: register it in KCM with
the folder as base path, and KCM shows what Git would change and which topics drifted on Kafka.

```text
.
├── gitops-demo/          dedicated demo topics on the cluster of the KCM demo shop
│   ├── orders.yaml
│   ├── payments.yaml
│   ├── reference-data.yaml
│   ├── clickstream.yaml
│   └── topic-metadata.yaml
├── starter/              one team on an existing cluster: topics, topic metadata, access
│   ├── topics.yaml
│   ├── topic-metadata.yaml
│   └── access.yaml
├── platform/             an environment, its Kafka cluster and connections, secrets by reference
│   ├── environment.yaml
│   └── connections.yaml
└── tools/validate.py     offline checks run on every pull request
```

| Folder | Kinds | Targets |
|---|---|---|
| `gitops-demo/` | `Topic`, `TopicMetadata` | the cluster `shop-prod-eu` of the environment `Production EU` of the KCM demo stack; every topic is prefixed `gitops-demo.` so that the topics of the shop itself are never touched |
| `starter/` | `Topic`, `TopicMetadata`, `RoleGroup`, `ServiceAccount`, `RoleBinding` | an existing cluster, `/groups/Sandbox/clusters/local`: change the path to yours |
| `platform/` | `KcmGroup`, `KafkaCluster`, `SchemaRegistry`, `KafkaConnect`, `KsqlEndpoint` | creates the environment `Staging` and its cluster `main` (placeholder host names) |

## Editions

| Kinds | Edition |
|---|---|
| `RoleGroup`, `ServiceAccount`, `RoleBinding` (access as code) | every edition |
| `KcmGroup`, `KafkaCluster`, `KafkaConnect`, `SchemaRegistry`, `KsqlEndpoint`, `Topic`, `TopicMetadata` | Team and Enterprise |
| `TopicMetadata` | also needs the topic metadata module |
| Drift of the topics declared in Git | every edition; the drift alert rule comes with alerting (Team and above) |

The preview of a repository works in every edition: it tells which declarations your edition cannot apply.

## Document format

```yaml
apiVersion: kcm.kcmhub.io/v1
kind: Topic
metadata:
  name: shop-prod-eu.gitops-demo.orders.created   # unique per kind: letters, digits and ._@:- only
spec:
  cluster: /groups/Production%20EU/clusters/shop-prod-eu
  name: gitops-demo.orders.created
  partitions: 6                         # can only grow
  replicationFactor: 3                  # set at creation
  configs:
    retention.ms: "604800000"
  deletionPolicy: Retain                # Retain (default) or Delete
```

- Several documents per file (separated by `---`), in `.yaml`, `.yml` or `.json` files, in any sub folder
  of the base path.
- A cluster is named by path, `/groups/<environment>/clusters/<cluster>` (a space is written `%20`, a slash
  `%2F`), or by its uid (`clusterUid`), never both.
- Only the fields declared are managed. For a topic, a configuration that is not declared keeps its value.
- A topic that is no longer declared is kept and released from management (`Retain`). With
  `deletionPolicy: Delete` it is deleted with its data, only by an apply that allows destruction.
- Secrets never go in the repository. A secret is a reference to a file of the directory set by
  `KCM_IAC_SECRETS_DIR` on the KCM server, for example `passwordFrom: { file: staging-main-sasl-password }`.
  KCM refuses a value in place of a reference.

The full reference is the "KCM as code" page of the KCM documentation.

## Plug a folder into KCM

KCM 1.11.0 reads Git and compares; it never applies on its own. The repository is public, so KCM clones
it anonymously over HTTPS.

1. In KCM, open **As code > Repositories > Add** (global ADMIN).
2. Repository URL `https://github.com/kcmhub/kcm-gitops-examples.git`, provider GitHub, branch `main`,
   base path `gitops-demo` (or `starter`, `platform`), authentication **None**. **Test** lists the branches.
3. **Preview** lists the files, documents and kinds found. With the plan, it shows what an apply would
   change with your rights and edition. Fix the cluster paths here if they do not match your KCM.
4. Save with the mode **Detect**: KCM polls the branch (every 5 minutes by default) and shows when Git is
   ahead of what was applied.
5. Apply the declarations, then tell KCM which commit is in place:
   - from CI, with a full apply of the folder at that commit:

     ```bash
     # every declaration file of the base path, one YAML stream (order does not matter)
     find gitops-demo -type f \( -name '*.yaml' -o -name '*.yml' -o -name '*.json' \) | sort |
       while read -r f; do echo '---'; cat "$f"; echo; done > all.yaml
     curl -X POST "$KCM_URL/api/v1/iac/apply?source=git:<source>&revision=$(git rev-parse HEAD)" \
          -H "Authorization: Bearer $KCM_TOKEN" -H "Content-Type: application/yaml" --data-binary @all.yaml
     ```

     `<source>` is the IaC source shown on the repository page (`git:` followed by the slug of its name).
     Missing topics are created; topics that already match are adopted without any change on Kafka.
     The objects applied become managed by the source: read only in the KCM UI and API, so that Git
     stays the reference.
   - or, when everything declared is known to be in place, **Mark the head as applied** on the repository
     page (global ADMIN). The status becomes "Synced". This records the commit only: objects never
     applied through the source stay unmanaged and are not checked for drift.
6. Open **As code > Drift**. Topics applied through the source are compared with Kafka every 10 minutes
   (`KCM_IAC_DRIFT_INTERVAL`), or at once with **Check now**.

### Try the drift detection

1. Register `gitops-demo`. The preview plans the creation of its 6 topics and of the metadata of 3 of them.
2. Apply it through the API as above, wait for the status "Synced".
3. Change the retention of `gitops-demo.orders.created` on Kafka outside KCM, for example with the Kafka
   command line tools.
4. Within one drift interval, or after **Check now**, the topic shows as drifted, with the declared and the
   live value of `retention.ms`. Put the retention back, or change it in Git through a pull request.

## Contributing

- Open a pull request; the maintainers listed in `.github/CODEOWNERS` review every change.
- Run the checks locally before pushing:

  ```bash
  python -m pip install --require-hashes -r tools/requirements.txt
  python tools/validate.py
  ```

- No secrets, no real host names, IP addresses, people or company names: see [SECURITY.md](SECURITY.md).

## License

[Apache License 2.0](LICENSE).
