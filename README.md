# KCM GitOps examples

Example declarations of [KCM (Kafka Cluster Manager)](https://kcmhub.io) as code, laid out to be read by
KCM GitOps (KCM 2.0.0 and later). Each top level folder is one **attached folder** of KCM: a folder
attached to the **Platform** (environments, connections, access) or to one **Kafka cluster** (its topics).
The cluster folders are themselves declared as code, in `attached-folders/` ("app of apps").

> KCM 1.11.0 read one source per repository registration, with the cluster named in every file. That
> layout is kept on the tag [`kcm-1.11`](../../tree/kcm-1.11). See
> [Upgrading from KCM 1.11.0](#upgrading-from-kcm-1110).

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
| `GitOpsBinding` (attached folders as code) | every edition, applied by a global administrator; KCM applying a folder itself (`Approval` and `Auto` modes) needs Team or above |
| `TrustCertificate` | Team and Enterprise, global administrator, always approved by a global administrator (not in this repository, see below) |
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

KCM reads Git and compares. The folders of this repository are in `Detect` mode: your CI applies them and
tells KCM which commit it applied. With the Team edition, a global administrator can instead let KCM
apply a folder itself (see [Let KCM apply a folder](#let-kcm-apply-a-folder)). The repository is public,
so KCM clones it anonymously over HTTPS.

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

### Let KCM apply a folder

Team edition and above, set by a global administrator. Instead of `Detect`, a folder is given a mode and
the **service account** KCM plans and applies as (an enabled service account without a global role, with
the rights needed on the topics):

- `Approval`: each new head is planned and the run waits for an approval by a global administrator or an
  administrator of the cluster.
- `Auto`: the head is applied at once, unless a rule makes the run wait for an approval (first apply,
  destructive change, access or attached folders changed, mass creation or deletion).

The commented lines of `starter-topics` in `attached-folders/folders.yaml` show the two fields. While KCM
applies a folder, the CI no longer applies it (409 `KCM-2220`). `attached-folders/` itself stays in
`Detect`: declarations of attached folders are applied by a global administrator, never by KCM.
Keep `Off` and `On` quoted if you write them in YAML: unquoted, they are read as booleans.

### Try the drift detection

1. Attach `attached-folders` and apply it. The folder `gitops-demo` appears; its plan creates 6 topics
   and the metadata of 3 of them.
2. Apply `gitops-demo` through the API as above, wait for the status "Synced".
3. Change the retention of `gitops-demo.orders.created` on Kafka outside KCM, for example with the Kafka
   command line tools.
4. Within one drift interval, or after **Check now**, the topic shows as drifted, with the declared and the
   live value of `retention.ms`. Put the retention back, or change it in Git through a pull request.

## Upgrading from KCM 1.11.0

KCM 1.11.0 read one Git repository as one IaC source, with the cluster named in every file. The files
of that layout are on the tag [`kcm-1.11`](../../tree/kcm-1.11); this branch is the 2.0.0 layout, where a
repository is only a connection and each folder is attached on its own.

On upgrade nothing is lost and nothing is applied. Your 1.11.0 repository shows **To re-attach** in
**As code > Repositories**: use **Attach a folder**, and the wizard fills in the branch, the folder, the
mode, the target and the 1.11.0 writer, and shows what it takes over. The folder adopts the marks of the
source, takes over the revision applied in 1.11.0 when it is still in the history with the same content
(so it shows **Synced** at the first check), and keeps the service account your CI used. Until then, CI
applies of the `git:` source answer 409 `KCM-2217`, and the old repository routes `sync`, `runs`, `changes`
and `mark-applied` answer 410 `KCM-2224` with the route of the attached folder. Files of a cluster folder
no longer name their cluster. See the
[upgrade guide](https://kcmhub.io/docs/upgrade.html#to-2-0-0).

## Trusted certificates

KCM 2.0.0 can declare a private CA as code (kind `TrustCertificate`, the PEM inline). It is not in this
repository: a trusted certificate is trusted for all outgoing TLS of KCM, only a global administrator can
declare it, and its run always waits for the approval of a global administrator. See the "KCM as code"
page of the KCM documentation.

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
