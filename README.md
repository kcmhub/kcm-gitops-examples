# KCM GitOps examples

Example declarations of [KCM (Kafka Cluster Manager)](https://kcmhub.io) as code, laid out to be read by
KCM GitOps (KCM 1.12.0 and later). Each top level folder is one **attached folder** of KCM: a folder
attached to the **Platform** (environments, connections, access) or to one **Kafka cluster** (its topics).
The cluster folders are themselves declared as code, in `attached-folders/` ("app of apps").

> KCM 1.11.0 read one source per repository registration, with the cluster named in every file. That
> layout is kept on the tag [`kcm-1.11`](../../tree/kcm-1.11).

```text
.
├── attached-folders/     Platform: declares the cluster folders below (GitOpsBinding)
│   └── folders.yaml
├── gitops-demo/          cluster shop-prod-eu: dedicated demo topics next to the KCM demo shop
│   ├── orders.yaml
│   ├── payments.yaml
│   ├── reference-data.yaml
│   ├── clickstream.yaml
│   └── topic-metadata.yaml
├── starter-topics/       cluster of your choice: the topics of one team and their metadata
│   ├── topics.yaml
│   └── topic-metadata.yaml
├── starter-access/       Platform: the access of that team (role group, service account, grants)
│   └── access.yaml
├── platform/             Platform: an environment, its Kafka cluster and connections, secrets by reference
│   ├── environment.yaml
│   └── connections.yaml
└── tools/validate.py     offline checks run on every pull request
```

| Folder | Attached to | Kinds |
|---|---|---|
| `attached-folders/` | the Platform, in KCM (kind `GitOpsBinding` only) | `GitOpsBinding`: `gitops-demo` and `starter-topics` |
| `gitops-demo/` | the cluster `shop-prod-eu` of the environment `Production EU` of the KCM demo stack, by `attached-folders/` | `Topic`, `TopicMetadata`, prefixed `gitops-demo.` only, so that the topics of the shop itself are never touched |
| `starter-topics/` | an existing cluster, `/groups/Sandbox/clusters/local`, by `attached-folders/`: change the path to yours | `Topic`, `TopicMetadata`, prefixed `orders.` or `customers.` |
| `starter-access/` | the Platform, in KCM | `RoleGroup`, `ServiceAccount`, `RoleBinding` (scopes on `/groups/Sandbox/clusters/local`) |
| `platform/` | the Platform, in KCM | `KcmGroup`, `KafkaCluster`, `SchemaRegistry`, `KafkaConnect`, `KsqlEndpoint`: creates the environment `Staging` and its cluster `main` (placeholder host names) |

## Editions

| Kinds | Edition |
|---|---|
| `RoleGroup`, `ServiceAccount`, `RoleBinding` (access as code) | every edition |
| `GitOpsBinding` (attached folders as code) | every edition, applied by a global administrator |
| `KcmGroup`, `KafkaCluster`, `KafkaConnect`, `SchemaRegistry`, `KsqlEndpoint`, `Topic`, `TopicMetadata` | Team and Enterprise |
| `TopicMetadata` | also needs the topic metadata module |
| Drift of the topics declared in Git | every edition; the drift alert rule comes with alerting (Team and above) |

The preview of a repository works in every edition: it tells which declarations your edition cannot apply.

## Document format

In a cluster folder, a file never names the cluster: the folder is attached to it. A topic is named
by its Kafka name, `metadata.name` (or `spec.name`; `spec.topic` for `TopicMetadata`).

```yaml
apiVersion: kcm.kcmhub.io/v1
kind: Topic
metadata:
  name: gitops-demo.orders.created      # the Kafka name, within the topicPrefixes of the folder
spec:
  partitions: 6                         # can only grow
  replicationFactor: 3                  # set at creation
  configs:
    retention.ms: "604800000"
  deletionPolicy: Retain                # Retain (default) or Delete
```

- Several documents per file (separated by `---`), in `.yaml`, `.yml` or `.json` files, in any sub folder
  of the base path.
- In a Platform folder, a cluster is named by path, `/groups/<environment>/clusters/<cluster>` (a space is
  written `%20`, a slash `%2F`), or by its uid (`clusterUid`), never both.
- Only the fields declared are managed. For a topic, a configuration that is not declared keeps its value.
- A topic that is no longer declared is kept and released from management (`Retain`). With
  `deletionPolicy: Delete` it is deleted with its data, only by an apply that allows destruction.
- Secrets never go in the repository. A secret is a reference to a file of the directory set by
  `KCM_IAC_SECRETS_DIR` on the KCM server, for example `passwordFrom: { file: staging-main-sasl-password }`.
  KCM refuses a value in place of a reference.

The full reference is the "KCM as code" page of the KCM documentation.

## Plug the folders into KCM

KCM reads Git and compares; it never applies on its own. The repository is public, so KCM clones it
anonymously over HTTPS.

1. In KCM, open **As code > Repositories > Add** (global ADMIN): name `kcm-gitops-examples` (the
   declarations of `attached-folders/` refer to it by this name), URL
   `https://github.com/kcmhub/kcm-gitops-examples.git`, provider GitHub, branch `main`, authentication
   **None**. **Test** lists the branches.
2. **As code > Attached folders > Attach a folder**: folder `attached-folders`, target **Platform**, kind
   `GitOpsBinding`. Attach `platform` and `starter-access` the same way if you want them (target Platform).
3. Fix the cluster paths of `attached-folders/folders.yaml` if they do not match your KCM, then apply it
   (global ADMIN). The folder page shows the plan first: one `CREATE GitOpsBinding` per cluster folder.
   Apply `starter-access` before it: `starter-topics` names its service account `orders-ci` as a writer.
4. The cluster folders `gitops-demo` and `starter-topics` now appear in **Attached folders**, marked
   **As code**: they are read only in KCM (pausing aside) and change through `attached-folders/` in Git.
5. Apply each folder, then KCM knows which commit is in place:
   - from CI, with a full apply of the folder at that commit:

     ```bash
     # every declaration file of the folder, one YAML stream (order does not matter)
     find gitops-demo -type f \( -name '*.yaml' -o -name '*.yml' -o -name '*.json' \) | sort |
       while read -r f; do echo '---'; cat "$f"; echo; done > all.yaml
     curl -X POST "$KCM_URL/api/v1/iac/apply?source=git:gitops-demo&revision=$(git rev-parse HEAD)" \
          -H "Authorization: Bearer $KCM_TOKEN" -H "Content-Type: application/yaml" --data-binary @all.yaml
     ```

     The source of a folder is shown on its page (`git:` followed by its name). Missing topics are
     created; topics that already match are adopted without any change on Kafka. The objects applied
     become managed by the folder: read only in the KCM UI and API, so that Git stays the reference.
   - or, when everything declared is known to be in place, **Mark the head as applied** on the folder
     page (global ADMIN). This records the commit only: objects never applied through the folder stay
     unmanaged and are not checked for drift.
6. Open **As code > Drift**. Topics applied through a folder are compared with Kafka every 10 minutes
   (`KCM_IAC_DRIFT_INTERVAL`), or at once with **Check now**.

Removing a `GitOpsBinding` from `attached-folders/` removes its folder at the next apply with
`allowDestroy=true` (prune). The topics stay in Kafka, released from management (`onRemove: Unmanage`)
or still marked (`onRemove: Keep`).

### Try the drift detection

1. Attach `attached-folders` and apply it. The folder `gitops-demo` appears; its plan creates 6 topics
   and the metadata of 3 of them.
2. Apply `gitops-demo` through the API as above, wait for the status "Synced".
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
