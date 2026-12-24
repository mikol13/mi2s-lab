"""Command line entry point of the Polish text crawler."""
import argparse
import logging
import signal

from crawler import Crawler
from dns_cache import install_dns_cache

log = logging.getLogger("crawler")


def parse_args():
    parser = argparse.ArgumentParser(description="Crawler for Polish text")
    parser.add_argument("--hours", type=float, default=0, help="stop after this many hours, 0 = no limit")
    parser.add_argument("--max-pages", type=int, default=0, help="stop after this many pages, 0 = no limit")
    parser.add_argument("--db", default="polish_corpus.db")
    parser.add_argument("--seeds", default="seeds.txt")
    parser.add_argument("--threads", type=int, default=48,
                        help="worker threads, each on a different site; --max-rps caps the traffic,"
                             " threads only cover slow sites")
    parser.add_argument("--delay", type=float, default=0.0, help="seconds each thread sleeps after every request")
    parser.add_argument("--domain-delay", type=float, default=1.0, help="min seconds between requests to one site")
    parser.add_argument("--probe-url", default="https://pl.wikipedia.org/robots.txt",
                        help="page used to check whether the internet works after many errors in a row")
    parser.add_argument("--max-rps", type=float, default=8.0,
                        help="max requests per second over all threads. 1M pages in 6 days needs"
                             " ~1.9 saved/s; about half of the fetched pages are saved")
    parser.add_argument("--new-sites-per-min", type=int, default=15,
                        help="max never-contacted sites started per minute; many new hosts look like a scan")
    parser.add_argument("--max-fails-per-min", type=int, default=10,
                        help="no new sites are started while this many connections failed in the last minute")
    parser.add_argument("--tlds", default="pl",
                        help="comma-separated TLDs of sites to crawl (seeds, big sites and sites that"
                             " already gave Polish pages are always allowed); empty = any site")
    parser.add_argument("--target", type=int, default=1_000_000,
                        help="pages wanted in the database; only used for the ETA in the log")
    parser.add_argument("--batch", type=int, default=50, help="URLs a thread takes from one site before moving on")
    parser.add_argument("--max-offline-min", type=float, default=30,
                        help="stop when the internet is unreachable for this many minutes")
    parser.add_argument("--big-sites", default="big_sites.txt",
                        help="file with 'domain max_urls' per line: sites allowed more than the default 3000 URLs")
    parser.add_argument("--no-sitemaps", action="store_true", help="do not read sitemaps")
    parser.add_argument("--log", help="write the log to this file")
    return parser.parse_args()


def install_signal_handlers():
    def _stop(signum, frame):
        raise KeyboardInterrupt
    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGHUP, _stop)


def setup_logging(log_file):
    logging.basicConfig(
        filename=log_file,
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(message)s",
    )


def read_seeds(path):
    with open(path, encoding="utf-8") as f:
        return [line.strip() for line in f if line.strip() and not line.startswith("#")]


def read_site_caps(path):
    site_caps = {}
    try:
        with open(path, encoding="utf-8") as f:
            for line in f:
                parts = line.split("#")[0].split()
                if parts:
                    site_caps[parts[0].lower()] = int(parts[1]) if len(parts) > 1 else 30000
    except FileNotFoundError:
        pass
    return site_caps


def build_crawler(args, site_caps):
    return Crawler(args.db, args.delay, args.domain_delay, args.probe_url, args.max_rps,
                   args.new_sites_per_min, args.batch, args.max_offline_min,
                   site_caps, not args.no_sitemaps, args.tlds.split(","),
                   args.max_fails_per_min, args.target)


def main():
    install_dns_cache()
    args = parse_args()
    install_signal_handlers()
    setup_logging(args.log)

    seeds = read_seeds(args.seeds)
    site_caps = read_site_caps(args.big_sites)
    log.info("%d sites with a raised URL limit", len(site_caps))

    crawler = build_crawler(args, site_caps)
    try:
        crawler.run(seeds, args.hours, args.max_pages, args.threads)
    except KeyboardInterrupt:
        log.info("stopped by user, run again to continue")
    finally:
        crawler.close()


if __name__ == "__main__":
    main()
