import asyncio

from app.kafka.producer import publish_email


async def main():

    await publish_email({
        "email_id": "EMAIL001",
        "sender": "customer@example.com",
        "subject": "Order delivery issue",
        "body": "My order has not arrived yet."
    })


if __name__ == "__main__":
    asyncio.run(main())