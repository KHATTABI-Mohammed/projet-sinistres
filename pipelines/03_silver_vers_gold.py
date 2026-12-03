"""Silver -> Gold : le modèle en étoile, alimenté par le Change Data Feed (CDF) de Silver.

Gold ne relit pas tout Silver : pour chaque table elle lit seulement les changements des versions
postérieures à la dernière version déjà traitée (mémorisée dans gold/_etat_cdf, comme le watermark LSN
côté SQL Server), suppressions comprises.

Tables produites :
  dim_date, dim_agence      reconstruites à chaque passage (petites, déterministes)
  dim_client                SCD2 : une ligne par version (ville, agence) d'un client
  dim_contrat               mise à jour sur place (type 1)
  fait_sinistre             une ligne par sinistre (snapshot cumulatif)

    docker compose --profile spark run --rm spark python pipelines/03_silver_vers_gold.py
"""
import os

from delta.tables import DeltaTable
from pyspark.sql import Window, functions as F

from qualite import separer_valides_rejetees
from spark_session import LANDING, chemin, get_spark

DATE_DEBUT_INITIALE = "1900-01-01"    # début de la 1re version d'un client : il existait déjà avant nous
DATE_FIN_OUVERTE = "9999-12-31"       # fin de la version actuelle
MOIS = ["janvier", "février", "mars", "avril", "mai", "juin", "juillet", "août",
        "septembre", "octobre", "novembre", "décembre"]
JOURS = ["lundi", "mardi", "mercredi", "jeudi", "vendredi", "samedi", "dimanche"]
ETAT = chemin("gold", "_etat_cdf")


# ------------------------------------------------------------------ suivi des versions du CDF
def version_courante(spark, chemin_table) -> int:
    return DeltaTable.forPath(spark, chemin_table).history(1).select("version").first()[0]


def version_traitee(spark, table) -> int:
    if not DeltaTable.isDeltaTable(spark, ETAT):
        return 0
    ligne = spark.read.format("delta").load(ETAT).filter(F.col("table_name") == table).first()
    return ligne["last_version"] if ligne else 0


def memoriser_version(spark, table, version):
    nouveau = spark.createDataFrame([(table, int(version))], "table_name STRING, last_version INT")
    if not DeltaTable.isDeltaTable(spark, ETAT):
        nouveau.write.format("delta").save(ETAT)
        return
    (DeltaTable.forPath(spark, ETAT).alias("t").merge(nouveau.alias("s"), "t.table_name = s.table_name")
        .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())


def lire_cdf(spark, table):
    """Changements de silver.<table> depuis la dernière version traitée. Retourne (DataFrame ou None, version)."""
    chemin_silver = chemin("silver", table)
    derniere = version_courante(spark, chemin_silver)
    deja = version_traitee(spark, table)
    if derniere <= deja:
        return None, derniere
    cdf = (spark.read.format("delta").option("readChangeFeed", "true")
           .option("startingVersion", deja + 1).option("endingVersion", derniere).load(chemin_silver))
    return cdf, derniere


def dernier_changement(cdf, cle):
    """Un seul changement par clé (le plus récent), en ignorant l'ancienne valeur des modifications."""
    w = Window.partitionBy(cle).orderBy(F.col("_commit_version").desc())
    return (cdf.filter("_change_type <> 'update_preimage'")
            .withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn"))


# ------------------------------------------------------------------ dimensions reconstruites
def charger_dim_date(spark):
    jours = spark.sql("SELECT explode(sequence(to_date('2020-01-01'), to_date('2030-12-31'), interval 1 day)) AS date")
    dim = jours.select(
        F.date_format("date", "yyyyMMdd").cast("int").alias("date_key"),
        "date",
        F.year("date").alias("annee"),
        F.quarter("date").alias("trimestre"),
        F.month("date").alias("mois"),
        F.element_at(F.array(*[F.lit(m) for m in MOIS]), F.month("date")).alias("nom_mois"),
        F.dayofmonth("date").alias("jour"),
        F.element_at(F.array(*[F.lit(j) for j in JOURS]), F.weekday("date") + 1).alias("nom_jour"),
        (F.weekday("date") >= 5).alias("est_weekend"),
    )
    # Membre spécial -1 : « pas encore atteinte » (une date NULL ferait perdre des lignes dans les jointures)
    inconnu = spark.createDataFrame(
        [(-1, None, None, None, None, "Non encore", None, "Non encore", False)],
        "date_key INT, date DATE, annee INT, trimestre INT, mois INT, nom_mois STRING, "
        "jour INT, nom_jour STRING, est_weekend BOOLEAN")
    dim.unionByName(inconnu).write.format("delta").mode("overwrite").option("overwriteSchema", "true") \
        .save(chemin("gold", "dim_date"))
    print("  dim_date     2020-2030 + membre -1")


def charger_dim_agence(spark):
    ag = spark.read.parquet(str(LANDING / "agence"))
    a, p = ag.alias("a"), ag.alias("p")
    dim = (a.join(p, F.col("a.agence_parent_id") == F.col("p.agence_id"), "left")
           .select(F.col("a.agence_id").alias("agence_sk"),
                   F.col("a.agence_id"),
                   F.col("a.nom").alias("agence_nom"),
                   F.coalesce(F.col("p.agence_id"), F.col("a.agence_id")).alias("region_id"),   # hiérarchie aplatie
                   F.coalesce(F.col("p.nom"), F.col("a.nom")).alias("region_nom")))
    dim.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(chemin("gold", "dim_agence"))
    print(f"  dim_agence   {dim.count()} lignes (région aplatie dans la ligne)")


# ------------------------------------------------------------------ dim_client en SCD2
def versions_client(spark, touches):
    """Historique SCD2 des clients `touches`, recalculé depuis TOUT l'historique de Bronze.

    Le CDF de Silver dit QUELS clients ont changé ; Bronze (qui garde chaque changement) dit COMMENT ils ont changé.
    Le résultat ne dépend que de Bronze : on peut donc reconstruire la dimension, déménagements compris, à l'identique.
    Une version commence quand (ville, agence) change ; la clé de substitution est déterministe : client_id * 100 + n°.
    """
    brut = spark.read.format("delta").load(chemin("bronze", "client_cdc")).join(touches, "client_id", "left_semi")
    valides, _ = separer_valides_rejetees("client", brut)            # mêmes règles qu'en Silver
    valides = valides.withColumn("ordre", F.concat("lsn", "seqval"))   # texte de largeur fixe : ordre alphabétique = chronologique

    suppressions = (valides.filter("op = 'D'").groupBy("client_id")
                    .agg(F.max("ordre").alias("suppr_ordre"), F.max_by(F.to_date("change_ts"), "ordre").alias("suppr_date")))

    evenements = (valides.filter("op <> 'D'")
                  .withColumn("hash_diff", F.sha2(F.concat_ws("|", F.col("ville"), F.col("agence_id").cast("string")), 256)))
    w = Window.partitionBy("client_id").orderBy("ordre")
    evenements = (evenements
                  .withColumn("debut_version", (F.lag("hash_diff").over(w).isNull()
                                                | (F.lag("hash_diff").over(w) != F.col("hash_diff"))).cast("int"))
                  .withColumn("no_version", F.sum("debut_version").over(w.rowsBetween(Window.unboundedPreceding, 0))))

    versions = (evenements.groupBy("client_id", "no_version").agg(
        F.min_by("updated_at", "ordre").alias("debut_ts"),
        F.max("ordre").alias("fin_ordre"),
        # attributs de la version = ceux du dernier changement de la période (nom et e-mail non suivis : mis à jour sur place)
        *[F.max_by(c, "ordre").alias(c) for c in ("nom", "email", "ville", "agence_id", "hash_diff")]))

    wv = Window.partitionBy("client_id").orderBy("no_version")
    versions = (versions
                .withColumn("date_debut", F.when(F.col("no_version") == 1, F.lit(DATE_DEBUT_INITIALE).cast("date"))
                                           .otherwise(F.to_date("debut_ts")))
                .withColumn("suivante", F.lead("date_debut").over(wv))
                .join(suppressions, "client_id", "left"))
    derniere = F.col("suivante").isNull()
    supprime = derniere & F.col("suppr_ordre").isNotNull() & (F.col("suppr_ordre") > F.col("fin_ordre"))
    date_fin = (F.when(~derniere, F.col("suivante")).when(supprime, F.col("suppr_date"))
                 .otherwise(F.lit(DATE_FIN_OUVERTE).cast("date")))
    return versions.select(
        (F.col("client_id") * 100 + F.col("no_version")).cast("int").alias("client_sk"),
        "client_id", "nom", "email", "ville", "agence_id", "date_debut", date_fin.alias("date_fin"),
        (derniere & ~supprime).cast("int").alias("est_actuel"), "hash_diff")


def charger_dim_client(spark):
    (DeltaTable.createIfNotExists(spark).location(chemin("gold", "dim_client"))
        .addColumn("client_sk", "INT").addColumn("client_id", "BIGINT").addColumn("nom", "STRING")
        .addColumn("email", "STRING").addColumn("ville", "STRING").addColumn("agence_id", "BIGINT")
        .addColumn("date_debut", "DATE").addColumn("date_fin", "DATE")
        .addColumn("est_actuel", "INT").addColumn("hash_diff", "STRING").execute())
    cdf, derniere = lire_cdf(spark, "client")
    if cdf is None:
        print("  dim_client   rien de nouveau")
        return
    touches = cdf.select("client_id").distinct()
    versions = versions_client(spark, touches).cache()
    # MERGE sur la clé de substitution (déterministe) : une seule opération atomique, rejouable sans effet de bord
    (DeltaTable.forPath(spark, chemin("gold", "dim_client")).alias("t")
        .merge(versions.alias("s"), "t.client_sk = s.client_sk")
        .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
    memoriser_version(spark, "client", derniere)
    print(f"  dim_client   {touches.count()} clients recalculés, {versions.count()} versions écrites")


# ------------------------------------------------------------------ dim_contrat (type 1)
def charger_dim_contrat(spark):
    (DeltaTable.createIfNotExists(spark).location(chemin("gold", "dim_contrat"))
        .addColumn("contrat_sk", "BIGINT").addColumn("contrat_id", "BIGINT").addColumn("client_id", "BIGINT")
        .addColumn("type_contrat", "STRING").addColumn("prime_annuelle", "DECIMAL(10,2)")
        .addColumn("date_debut", "DATE").addColumn("statut", "STRING").execute())
    cdf, derniere = lire_cdf(spark, "contrat")
    if cdf is None:
        print("  dim_contrat  rien de nouveau")
        return
    ch = dernier_changement(cdf, "contrat_id")
    upserts = (ch.filter("_change_type <> 'delete'")
               .select(F.col("contrat_id").alias("contrat_sk"), "contrat_id", "client_id", "type_contrat",
                       "prime_annuelle", "date_debut", "statut"))
    supprimes = ch.filter("_change_type = 'delete'").select("contrat_id")
    cible = chemin("gold", "dim_contrat")
    (DeltaTable.forPath(spark, cible).alias("t").merge(upserts.alias("s"), "t.contrat_id = s.contrat_id")
        .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
    (DeltaTable.forPath(spark, cible).alias("t").merge(supprimes.alias("d"), "t.contrat_id = d.contrat_id")
        .whenMatchedDelete().execute())
    memoriser_version(spark, "contrat", derniere)
    print(f"  dim_contrat  {ch.count()} changements appliqués")


# ------------------------------------------------------------------ fait_sinistre
def cle_date(colonne):
    """Date -> clé entière yyyymmdd ; date absente -> -1 (membre « Non encore » de dim_date)."""
    return F.coalesce(F.date_format(colonne, "yyyyMMdd").cast("int"), F.lit(-1))


def charger_fait(spark):
    (DeltaTable.createIfNotExists(spark).location(chemin("gold", "fait_sinistre"))
        .addColumn("sinistre_id", "BIGINT").addColumn("client_sk", "INT").addColumn("contrat_sk", "BIGINT")
        .addColumn("agence_sk", "BIGINT").addColumn("date_survenance_key", "INT")
        .addColumn("date_declaration_key", "INT").addColumn("date_expertise_key", "INT")
        .addColumn("date_reglement_key", "INT").addColumn("statut", "STRING")
        .addColumn("montant_estime", "DECIMAL(12,2)").addColumn("montant_paye", "DECIMAL(12,2)")
        .addColumn("delai_declaration_j", "INT").addColumn("delai_reglement_j", "INT").execute())

    cdf_s, v_sinistre = lire_cdf(spark, "sinistre")
    cdf_p, v_paiement = lire_cdf(spark, "paiement")
    touches = [c.select("sinistre_id").distinct() for c in (cdf_s, cdf_p) if c is not None]
    if not touches:
        print("  fait_sinistre rien de nouveau")
        return
    # Sinistres concernés : ceux qui ont changé, ET ceux dont un paiement a changé (montant_paye à recalculer)
    ids = touches[0] if len(touches) == 1 else touches[0].union(touches[1])
    ids = ids.distinct().cache()

    silver_sinistre = spark.read.format("delta").load(chemin("silver", "sinistre"))
    contrats = spark.read.format("delta").load(chemin("silver", "contrat")).select("contrat_id", "client_id")
    paiements = (spark.read.format("delta").load(chemin("silver", "paiement"))
                 .groupBy("sinistre_id").agg(F.sum("montant").alias("montant_paye")))
    dim_client = spark.read.format("delta").load(chemin("gold", "dim_client")).alias("dc")

    x = (silver_sinistre.join(ids, "sinistre_id").join(contrats, "contrat_id", "left")
         .join(paiements, "sinistre_id", "left").alias("x"))
    # Le sinistre pointe vers la version du client valable le jour de la déclaration (début inclus, fin exclue)
    x = x.join(dim_client,
               (F.col("x.client_id") == F.col("dc.client_id"))
               & (F.col("x.date_declaration") >= F.col("dc.date_debut"))
               & (F.col("x.date_declaration") < F.col("dc.date_fin")), "left")
    fait = x.select(
        F.col("x.sinistre_id"),
        F.coalesce(F.col("dc.client_sk"), F.lit(-1)).alias("client_sk"),
        F.col("x.contrat_id").alias("contrat_sk"),
        F.coalesce(F.col("dc.agence_id"), F.lit(-1)).alias("agence_sk"),
        cle_date(F.col("x.date_survenance")).alias("date_survenance_key"),
        cle_date(F.col("x.date_declaration")).alias("date_declaration_key"),
        cle_date(F.col("x.date_expertise")).alias("date_expertise_key"),
        cle_date(F.col("x.date_reglement")).alias("date_reglement_key"),
        F.col("x.statut"), F.col("x.montant_estime"),
        F.coalesce(F.col("x.montant_paye"), F.lit(0)).cast("decimal(12,2)").alias("montant_paye"),
        F.datediff("x.date_declaration", "x.date_survenance").alias("delai_declaration_j"),
        F.when((F.col("x.statut") == "REGLE") & F.col("x.date_reglement").isNotNull(),
               F.datediff("x.date_reglement", "x.date_declaration")).alias("delai_reglement_j"))

    cible = chemin("gold", "fait_sinistre")
    (DeltaTable.forPath(spark, cible).alias("t").merge(fait.alias("s"), "t.sinistre_id = s.sinistre_id")
        .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
    if os.getenv("PANNE_GOLD") == "apres_merge":     # panne simulée pour les tests d'idempotence (tests/test_idempotence.py)
        raise RuntimeError("Panne simulée : Gold plante après le MERGE, avant de mémoriser les versions")
    # Sinistres qui ont disparu de Silver (suppression à la source) : on les retire aussi de Gold
    supprimes = ids.join(silver_sinistre.select("sinistre_id"), "sinistre_id", "left_anti")
    n_suppr = supprimes.count()
    (DeltaTable.forPath(spark, cible).alias("t").merge(supprimes.alias("d"), "t.sinistre_id = d.sinistre_id")
        .whenMatchedDelete().execute())
    memoriser_version(spark, "sinistre", v_sinistre)
    memoriser_version(spark, "paiement", v_paiement)
    print(f"  fait_sinistre {ids.count()} sinistres recalculés, {n_suppr} supprimés")


def main():
    spark = get_spark("silver-vers-gold")
    print("Silver -> Gold")
    charger_dim_date(spark)
    charger_dim_agence(spark)
    charger_dim_client(spark)
    charger_dim_contrat(spark)
    charger_fait(spark)
    print("Comptages Gold :")
    for t in ("dim_date", "dim_agence", "dim_client", "dim_contrat", "fait_sinistre"):
        print(f"  gold.{t:14s} {spark.read.format('delta').load(chemin('gold', t)).count():>7} lignes")
    spark.stop()


if __name__ == "__main__":
    main()
