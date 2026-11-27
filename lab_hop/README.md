# Lab 11 — Apache Hop sur Onyxia (lab-2-1 + lab-2-2)

Khaled Mohamed Telmidy — ING4 Data & IA, groupe 6

## Contenu du dossier

| Chemin | Rôle |
| --- | --- |
| `setup_hop.sh` | lab-2-1 : `server.xml` + ConfigMap, PVC, Deployment `apache/hop-web:2.19.0`, Service, Ingress, Secret `hop-s3` |
| `pipelines/silver-users.hpl` | pipeline users construit selon l'énoncé (Text file input → String operations → Select values → Regex evaluation → Filter rows → Parquet / quarantaine) |
| `pipelines/silver-orders.hpl` | pipeline orders fourni par le cours |
| `hop-project/` | projet Hop copié depuis le pod (`kubectl cp`), avec `project-config.json`, `hop-project-env.json` et les métadonnées (`s3-connection/onyxia.json`, `pipeline-run-configuration/local.json`) |
| `outputs/` | logs de déploiement et d'exécution, listing S3, vérification DuckDB |

## Déploiement (lab-2-1)

```bash
bash lab_hop/setup_hop.sh
```

Le quota du namespace est de 4 Gi : Trino, Polaris et son PostgreSQL sont mis en pause (`kubectl scale --replicas=0`) avant de déployer Hop Web (limite 2000Mi). Pour les relancer :

```bash
kubectl scale deployment/hop-web --replicas=0
kubectl scale statefulset/polaris-postgresql --replicas=1
kubectl scale deployment/polaris deployment/trino-coordinator --replicas=1
```

Les identifiants S3 sont temporaires. Quand ils expirent, il faut recharger le profil Onyxia, recréer le secret `hop-s3` puis `kubectl rollout restart deployment/hop-web`. Aucune clé n'est écrite dans le projet : la connexion S3 utilise l'authentification `Default` (variables d'environnement du pod).

## Projet, environnement, connexion S3 (lab-2-2)

- Projet `hop-project` dans `/home/hop/hop-project` (PVC), environnement `hop-project-development` avec `LAB_BUCKET_NAME` et `AWS_S3_ENDPOINT`.
- Connexion S3 : région `us-east-1`, authentification `Default`, endpoint `https://${AWS_S3_ENDPOINT}`, path-style coché.
- Le schéma VFS est exactement le nom de la connexion : elle est nommée `onyxia` (minuscules) pour correspondre à `onyxia://${LAB_BUCKET_NAME}`.

### Exécution

```bash
kubectl exec deploy/hop-web -- /usr/local/tomcat/webapps/ROOT/hop-run.sh \
  -j hop-project -e hop-project-development -r local \
  -f '${PROJECT_HOME}/pipelines/silver-users.hpl'
```

Remarque : avec `hop-run.sh` (CLI 2.19.0), le schéma `onyxia://` n'a pas été résolu (`Text file input - No file(s) specified`), alors que le même pipeline fonctionne en local et que le bucket est accessible avec `aws`. Les pipelines ont donc été exécutés dans le pod Hop avec `-p DATA_ROOT=/tmp/data` sur une copie de `bronze/`, puis la sortie a été déposée dans `s3://$LAB_BUCKET_NAME/silver/hop/` avec `aws s3 cp`. Les pipelines eux-mêmes ne changent pas : `DATA_ROOT` reste `onyxia://${LAB_BUCKET_NAME}` par défaut.

## Vérification (DuckDB sur S3)

```
source: s3://user-k-mohamedtelmidy-ece/silver/hop/
users = 50, with_city = 44
orders = 2829, units = 8615, first_order = 2020-01-01 00:02:17.891+00, last_order = 2020-04-27 20:12:06.167+00
```

Users : résultat identique à l'énoncé (50 / 44). Orders : le `bronze/orders.csv` de mon bucket contient 2829 lignes (contrôlé avec `wc -l` et `csv.DictReader`), pas 5000 comme dans l'énoncé. Les 2829 commandes passent toutes le filtre et le lookup : aucune n'est mise en quarantaine. Comme annoncé dans l'énoncé, les timestamps sont tronqués à la milliseconde.

## Questions

**Pourquoi `Unique rows` a-t-il besoin d'un `Sort rows` avant lui ? Que fait Spark à la place ?**

Hop traite les lignes en flux, une par une. `Unique rows` ne garde aucune table en mémoire : il compare seulement chaque ligne à la précédente. Il ne supprime donc les doublons que s'ils sont adjacents, d'où le tri préalable sur la clé (`order_id`). (Le transform `Unique rows (HashSet)` évite le tri, mais garde toutes les clés en mémoire.) Spark, avec `dropDuplicates()` / `distinct()`, n'a pas besoin de tri : il fait une agrégation par hachage. Il pré-agrège dans chaque partition, puis fait un shuffle qui envoie toutes les lignes d'une même clé dans la même partition, où un seul exemplaire est conservé. C'est distribué sur plusieurs executors, alors que le tri Hop se fait dans un seul processus.

**Comparer le pipeline users avec le DataFrame `stg_users` du lab Spark.**

Les deux font les mêmes transformations : trim des chaînes, `sex` en majuscules, `mail` en minuscules renommé `email`, `uuid` renommé `user_id`, `birthdate` typée en date, adresse découpée en `street` / `city` / `state` / `zip_code` avec la même regex, lignes invalides écartées. On obtient le même résultat (50 users dont 44 avec une ville). Les différences :

- Hop est visuel : chaque étape est un transform configuré dans l'interface, enregistré en XML (`.hpl`). Spark est du code (`withColumn`, `regexp_extract`, `filter`), versionné et testable comme n'importe quel programme.
- Hop exécute un flux ligne par ligne sur une seule machine (le pod Hop Web) : simple et rapide pour 50 lignes. Spark est distribué et paresseux (plan optimisé par Catalyst), conçu pour de gros volumes.
- Hop route explicitement les lignes rejetées vers une quarantaine CSV avec le Filter rows true/false. En Spark, il faut deux `filter` complémentaires et une écriture séparée.
- Le typage est déclaré dans le Text file input en Hop (format `yyyy-MM-dd`). En Spark, il passe par un schéma ou par `to_date`.
- Hop écrit un Parquet simple dans `silver/hop/`. Le lab Spark écrivait en Parquet/Iceberg avec un catalogue.
