"""Tests de l'extracteur Fakeddit sur un petit fichier TSV fabriqué pour l'occasion."""

import json

import pandas as pd

from app.extractors.fakeddit import FakedditExtractor
from tests.conftest import FakeHttp

COLUMNS = ["author", "clean_title", "created_utc", "domain", "hasImage", "id", "image_url",
           "linked_submission_id", "num_comments", "score", "subreddit", "title", "upvote_ratio",
           "2_way_label", "3_way_label", "6_way_label"]


def write_tsv(directory, n_rows=30):
    """Crée un TSV au format Fakeddit : n lignes avec image + 2 lignes sans image."""
    rows = [{
        "author": f"user{i}", "clean_title": f"title {i}", "created_utc": 1560491936.0 + i,
        "domain": "nytimes.com", "hasImage": True, "id": f"p{i}",
        "image_url": f"https://i.imgur.com/{i}.jpg", "linked_submission_id": None,
        "num_comments": 2.0, "score": 10, "subreddit": "nottheonion", "title": f"Title {i}!",
        "upvote_ratio": 0.9, "2_way_label": 1, "3_way_label": 0, "6_way_label": 0,
    } for i in range(n_rows)]
    rows.append({**rows[0], "id": "noimg1", "hasImage": False})
    rows.append({**rows[0], "id": "noimg2", "image_url": None})
    # Un commentaire r/psbattle_artwork (image retouchée) rattaché au post "abc"
    rows.append({**rows[0], "id": "comment1", "linked_submission_id": "abc", "num_comments": None,
                 "subreddit": "psbattle_artwork", "2_way_label": 0, "3_way_label": 2, "6_way_label": 4})
    directory.mkdir(parents=True, exist_ok=True)
    pd.DataFrame(rows, columns=COLUMNS).to_csv(directory / "sample.tsv", sep="\t", index=False)


def make_extractor(tmp_path, raw_dir, limit=10, files=("sample.tsv",)):
    config = {"source_dir": str(tmp_path / "source"), "directory": "fakeddit", "files": list(files),
              "limit": limit, "chunksize": 7, "random_seed": 42}
    # Validation des images désactivée : on teste ici la lecture du dataset
    return FakedditExtractor(config, {"check_images": False}, FakeHttp(), raw_dir)


def read_rows(raw_dir):
    return [json.loads(line) for f in (raw_dir / "fakeddit").glob("*.jsonl")
            for line in f.read_text(encoding="utf-8").splitlines()]


def test_fakeddit_samples_limit_rows_with_images_only(tmp_path, raw_dir):
    write_tsv(tmp_path / "source" / "fakeddit")
    stats = make_extractor(tmp_path, raw_dir, limit=10).run()
    rows = read_rows(raw_dir)
    assert stats.written == 10 and not stats.failed
    assert not {"fakeddit_noimg1", "fakeddit_noimg2"} & {r["id"] for r in rows}


def test_fakeddit_successive_runs_extract_new_rows(tmp_path, raw_dir):
    write_tsv(tmp_path / "source" / "fakeddit")          # 31 lignes éligibles
    for _ in range(4):
        make_extractor(tmp_path, raw_dir, limit=10).run()
    ids = [r["id"] for r in read_rows(raw_dir)]
    assert len(ids) == len(set(ids)) == 31                # tout extrait, aucun doublon


def test_fakeddit_sample_is_reproducible(tmp_path):
    write_tsv(tmp_path / "source" / "fakeddit")
    first = make_extractor(tmp_path, tmp_path / "raw1")._sample_rows()["id"].tolist()
    second = make_extractor(tmp_path, tmp_path / "raw2")._sample_rows()["id"].tolist()
    assert first == second                                # même graine -> même échantillon


def test_fakeddit_parsing(tmp_path, raw_dir):
    write_tsv(tmp_path / "source" / "fakeddit")
    make_extractor(tmp_path, raw_dir, limit=100).run()
    rows = {r["id"]: r for r in read_rows(raw_dir)}

    post = rows["fakeddit_p0"]
    assert post["title"] == "Title 0!"
    assert post["published_at"] == "2019-06-14T05:58:56Z"
    assert post["label_raw"] == "1" and post["label_source"] == "distant_supervision"
    assert post["extra"]["label_6_way_name"] == "vrai"
    assert post["extra"]["num_comments"] == 2 and isinstance(post["extra"]["num_comments"], int)
    assert post["url"] == "https://www.reddit.com/comments/p0"

    comment = rows["fakeddit_comment1"]
    assert comment["url"] == "https://www.reddit.com/comments/abc/_/comment1"
    assert comment["extra"]["label_6_way_name"] == "contenu_manipule"
    assert comment["extra"]["num_comments"] is None


def test_fakeddit_max_items_overrides_limit(tmp_path, raw_dir):
    write_tsv(tmp_path / "source" / "fakeddit")
    config = {"source_dir": str(tmp_path / "source"), "directory": "fakeddit",
              "files": ["sample.tsv"], "limit": 20, "chunksize": 7}
    stats = FakedditExtractor(config, {"check_images": False}, FakeHttp(), raw_dir, max_items=5).run()
    assert stats.written == 5


def test_fakeddit_missing_file_marks_source_failed(tmp_path, raw_dir):
    stats = make_extractor(tmp_path, raw_dir, files=("absent.tsv",)).run()
    assert stats.failed and stats.written == 0
