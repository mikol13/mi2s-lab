# mi2s-lab

Research code from the MI2S lab at NCKU (National Cheng Kung University, Taiwan).

## Goal

Build a multilingual speech translator that understands human emotion from audio alone and reproduces it accurately in the translation.

The project began with a practical need: helping elderly people in Taiwan who do not speak Chinese find their way around hospitals. It translates between Hakka, Taiwanese and other East Asian languages. The goal has since grown beyond that.

## Roadmap

| Step | Status |
|---|---|
| Collect text corpora for the languages we work with, starting with Polish (`crawler/`) | finished |
| Build a language engine on top of the corpora | planned |
| Add it to a multilingual translator | planned |
| Recognise emotion from speech and carry it into the translation | planned |

## Crawler

A multithreaded web crawler that collects Polish text into a SQLite database. It respects `robots.txt`, limits its request rate and filters pages by language.

```
cd crawler
python main.py --seeds seeds.txt --db polish_corpus.db --log crawler.log
python check_db.py polish_corpus.db
```

Run it from `crawler/` with the same `--db` to continue where it stopped. `python crawler.py --help` lists the options.

The crawled data is not in this repository.

## Setup

Python 3.10 to 3.13 (`lingua` did not install on 3.15).

```
git clone https://github.com/mikol13/mi2s-lab.git
cd mi2s-lab
python3.12 -m venv .venv
source .venv/bin/activate
pip install -r crawler/requirements.txt
```

## Credits

- Author: Mikołaj Żyszkiewicz
- Supervisor: Wen-Hsiang Lu
