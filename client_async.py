import asyncio
import csv
import io
import logging
from asyncio import Semaphore

import aiofiles
from aiolimiter import AsyncLimiter
import httpx
from httpx import AsyncClient, Response

rate_limiter = AsyncLimiter(20, 1)
sem = Semaphore(50)

out_filename = 'items_async.csv'


def endpoint_url(item_id: int) -> str:
    return f"http://127.0.0.1:8000/item/{item_id}"


async def save_response(body: dict):
    async with aiofiles.open(out_filename, 'a') as f:
        row = [
            body['order_id'],
            body['account_id'],
            body['company'],
            body['status'],
            body['currency'],
            body['subtotal'],
            body['tax'],
            body['total'],
            body['created_at']
        ]

        output = io.StringIO()
        csv.writer(output).writerow(row)
        await f.write(output.getvalue())


async def fetch_item(client: AsyncClient, item_id: int):
    async with sem, rate_limiter:
        url = endpoint_url(item_id)
        retries = 0

        while retries < 10:
            try:
                response = await client.get(url, timeout=2.0)
            except Exception as e:
                logging.warning(f"Request failed for {url}: {e}")
                continue

            code = response.status_code
            if code == 200:
                await save_response(response.json())
                break
            elif code == 429:
                retry_after = int(response.headers.get('Retry-After', '1'))

                logging.warning(f"Received 429 code. Retry in {retry_after} seconds")
                await asyncio.sleep(retry_after)
            elif code == 500:
                logging.warning(f"Received 500 code. Retry in 1 second")
                await asyncio.sleep(1)
            elif 400 <= code <= 499 and code != 429:
                logging.error(f"Received {code} code. Terminating...")
                return

            retries += 1

        if code != 200:
            logging.error(f"Haven't received 200 code after 10 retries. Terminating...")
            return


async def main():
    async with aiofiles.open(out_filename, 'w') as f:
        await f.write(",".join([
            "order_id", "account_id", "company", "status", "currency",
            "subtotal", "tax", "total", "created_at"
        ]) + "\n")

    async with httpx.AsyncClient() as client:
        tasks = [fetch_item(client, item_id) for item_id in range(1, 1001)]
        await asyncio.gather(*tasks)


asyncio.run(main())
