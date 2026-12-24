import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from bs4 import BeautifulSoup
import re
import threading
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import urlparse
import logging
from typing import NamedTuple
from divifilter_data_updater.helper_functions import clean_numeric_value


class ScrapeResult(NamedTuple):
    """
    What a scrape found for the stocks listed on DripInvesting.org. Every listed stock is in exactly one of the fields,
    so a stock in none of them is no longer listed.
    """
    stocks: list  # the scraped data, one dict per stock
    failed: list  # symbols whose page couldn't be read this time, scraping them again may work
    not_found: list  # symbols whose page doesn't exist (404), scraping them again won't help


class DripInvestingScraper:
    BASE_URL = "https://www.dripinvesting.org"
    STOCKS_URL = "https://www.dripinvesting.org/stocks/"

    def __init__(self, max_workers=4, stocks_url=None):
        self.max_workers = max_workers
        # Allow the stocks URL to be overridden via config; derive the site root
        # from it so relative ticker links still resolve correctly.
        if stocks_url:
            self.STOCKS_URL = stocks_url
            parsed = urlparse(stocks_url)
            self.BASE_URL = f"{parsed.scheme}://{parsed.netloc}"
        self._thread_local = threading.local()
        self.logger = logging.getLogger(__name__)

    def get_dataset_version(self):
        """
        Return DripInvesting.org's published dataset version - the `updated_gmt`
        timestamp embedded in the stocks index page - or None if it can't be
        determined. Used to skip the full scrape when the dataset is unchanged.

        Returns None on any fetch/parse failure so callers fail safe toward a
        full scrape (never skip on uncertainty).
        """
        try:
            response = self._get_session().get(self.STOCKS_URL, timeout=30)
            response.raise_for_status()
        except Exception as e:
            self.logger.warning(f"Could not fetch DripInvesting.org dataset version: {e}")
            return None

        match = re.search(r'"updated_gmt"\s*:\s*"([^"]+)"', response.text)
        if not match:
            self.logger.warning("updated_gmt not found on DripInvesting.org index page")
            return None
        return match.group(1)

    def _get_session(self):
        if not hasattr(self._thread_local, 'session'):
            session = requests.Session()
            session.headers.update({
                "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36"
            })
            retry_strategy = Retry(
                total=3,
                backoff_factor=1,
                status_forcelist=[429, 500, 502, 503, 504],
            )
            adapter = HTTPAdapter(max_retries=retry_strategy)
            session.mount("http://", adapter)
            session.mount("https://", adapter)
            self._thread_local.session = session
        return self._thread_local.session

    def get_tickers(self):
        """
        Scrapes the main stocks page and all pagination pages to find all ticker URLs.
        Returns a list of dictionaries: [{'symbol': 'JNJ', 'url': '...'}]

        Raises if the list can't be read to its end, as a partial list looks just like stocks having been delisted.
        """
        all_tickers = []
        seen_symbols = set()
        page = 1
        
        while True:
            # Construct URL for current page
            if page == 1:
                url = self.STOCKS_URL
            else:
                url = f"{self.STOCKS_URL}?stocks_page={page}"
            
            self.logger.info(f"Fetching tickers from page {page}: {url}")
            
            try:
                response = self._get_session().get(url, timeout=30)

                # If we get a 404, we might have reached the end (though usually it just returns empty or same page)
                if response.status_code == 404:
                    self.logger.info(f"Reached end of pagination at page {page} (404)")
                    break
                    
                response.raise_for_status()
                soup = BeautifulSoup(response.content, 'html.parser')
                
                # Find links ending with -dividend-history-calculator-returns/
                links = soup.find_all('a', href=re.compile(r'-dividend-history-calculator-returns/$'))
                
                # Track if we found any new tickers on this page
                found_any_new_on_this_page = False
                
                for link in links:
                    url_path = link['href']
                    text = link.get_text(strip=True)
                    
                    # Simple heuristic for ticker symbol
                    if text and text.isupper() and len(text) <= 5 and text not in seen_symbols:
                        if not url_path.startswith("http"):
                            url_path = self.BASE_URL + url_path if url_path.startswith("/") else self.BASE_URL + "/" + url_path
                        
                        all_tickers.append({
                            "symbol": text,
                            "url": url_path
                        })
                        seen_symbols.add(text)
                        found_any_new_on_this_page = True
                
                # If we didn't find any NEW tickers on this page, and it's not the first page, we stop.
                # Usually if you go past the last page, it either shows an empty list or the first page.
                if not found_any_new_on_this_page and page > 1:
                    self.logger.info(f"No new tickers found on page {page}, stopping pagination")
                    break
                
                # If the page had NO stock links at all, we also stop
                if not links:
                    self.logger.info(f"No stock links found on page {page}, stopping pagination")
                    break

                page += 1
                
                # Safety limit to prevent infinite loops (user said 7 pages, but we'll go up to 20)
                if page > 20:
                    raise RuntimeError("Reached safety limit of 20 pages before the end of the ticker list")
                    
            except Exception as e:
                self.logger.error(f"Error fetching tickers, stopped at page {page}: {e}")
                raise
        
        self.logger.info(f"Found {len(all_tickers)} unique tickers across {page-1} pages.")
        return all_tickers



    def get_stock_data(self, stock_info):
        """
        Fetches and parses data for a single stock.
        Returns None if the stock has no page (404), raises on any other failure.
        """
        symbol = stock_info["symbol"]
        url = stock_info["url"]
        
        try:
            response = self._get_session().get(url, timeout=30)
            if response.status_code == 404:
                self.logger.warning(f"No page found for {symbol} (404)")
                return None
            if response.status_code != 200:
                raise RuntimeError(f"unexpected status code {response.status_code}")
                
            soup = BeautifulSoup(response.content, 'html.parser')
            data = {"Symbol": symbol}
            
            # Helper to safely get text
            def get_text_safe(element):
                return element.get_text(strip=True) if element else None

            # 1. Parse Data Rows
            data_rows = soup.find_all("div", class_="data-row")
            for row in data_rows:
                label_elem = row.find("span", class_="data-label")
                value_elem = row.find("span", class_="data-value")
                
                if label_elem and value_elem:
                    label = get_text_safe(label_elem)
                    value = get_text_safe(value_elem)
                    
                    # Handle known mappings
                    if label == "Payouts/Year":
                        data["Payouts/ Year"] = value
                    elif label == "High (52W)":
                        data["High"] = value
                    elif label == "Low (52W)":
                        data["Low"] = value
                    elif label == "Fair Value (Blended)":
                        data["Fair Value"] = value
                    elif label == "FV (Blended) %":
                        data["FV %"] = value
                    elif label == "TTR 1Y - With Specials":
                        data["TTR 1Y"] = value
                    elif label == "TTR 3Y - With Specials":
                        data["TTR 3Y"] = value
                    elif label == "TTR 1Y - No Specials":
                        # If we already got TTR 1Y from With Specials, keep it or prioritizing
                        if "TTR 1Y" not in data or data["TTR 1Y"] is None:
                            data["TTR 1Y"] = value
                    elif label == "TTR 3Y - No Specials":
                        if "TTR 3Y" not in data or data["TTR 3Y"] is None:
                            data["TTR 3Y"] = value
                    else:
                        data[label] = value

            # 2. Parse Years/Streak
            years_tag = soup.find("span", class_="years-tag")
            if years_tag:
                years_text = get_text_safe(years_tag)
                # Extract number from "63 Years"
                match = re.search(r'(\d+)', years_text)
                if match:
                    data["No Years"] = match.group(1)
            
            # 3. Clean numeric fields
            # These fields need to be numeric for filtering/comparison
            numeric_fields = [
                "No Years", "Price", "Div Yield", "5Y Avg Yield", "Current Div", "Annualized",
                "DGR 1Y", "DGR 3Y", "DGR 5Y", "DGR 10Y", "TTR 1Y", "TTR 3Y",
                "Chowder Number", "PEG", "P/E", "P/BV", "ROE", "NPM", "ROTC",
                "Debt/Capital", "CF/Share", "Revenue 1Y",
                "High", "Low", "Payout Ratio", "Market Cap", "Fair Value", "FV %"
            ]
            
            for field in numeric_fields:
                if field in data:
                    data[field] = clean_numeric_value(data[field])
            
            # 4. Ensure essential columns exist (fill with None if missing)
            essential_cols = [
                "Company", "Sector", "Industry", "No Years", "Price", "Div Yield", "5Y Avg Yield", 
                "Current Div", "Payouts/ Year", "Annualized", "Low", "High", "DGR 1Y", "DGR 3Y", "DGR 5Y", 
                "DGR 10Y", "TTR 1Y", "TTR 3Y", "Fair Value", "FV %", "Chowder Number",
                "Revenue 1Y", "NPM", "CF/Share", "ROE", "Debt/Capital", "ROTC", "P/E", "P/BV", "PEG"
            ]
            for col in essential_cols:
                if col not in data:
                    data[col] = None

            return data

        except Exception as e:
            self.logger.error(f"Error processing {symbol}: {e}")
            raise


    def scrape_all_data(self):
        """
        Main method to orchestrate scraping. Returns a ScrapeResult, raises if the list of tickers is incomplete.
        """
        tickers = self.get_tickers()
        result = ScrapeResult(stocks=[], failed=[], not_found=[])
        
        self.logger.info(f"Starting scrape for {len(tickers)} stocks with {self.max_workers} threads...")
        
        with ThreadPoolExecutor(max_workers=self.max_workers) as executor:
            futures = [executor.submit(self.get_stock_data, ticker_info) for ticker_info in tickers]

        for ticker_info, future in zip(tickers, futures):
            if future.exception() is not None:
                result.failed.append(ticker_info['symbol'])
            elif future.result() is None:
                result.not_found.append(ticker_info['symbol'])
            else:
                result.stocks.append(future.result())

        if result.failed:
            self.logger.warning(f"Failed to scrape {len(result.failed)} tickers: {result.failed}")
        if result.not_found:
            self.logger.warning(f"No page found for {len(result.not_found)} listed tickers: {result.not_found}")
        self.logger.info(f"Scraping complete. Collected data for {len(result.stocks)}/{len(tickers)} stocks.")
        return result

if __name__ == "__main__":
    # Simple test run
    scraper = DripInvestingScraper(max_workers=4)
    tickers = scraper.get_tickers()
    print(f"Found {len(tickers)} tickers")
    if tickers:
        print("Fetching first stock:", tickers[0])
        data = scraper.get_stock_data(tickers[0])
        print("Data:", data)
