#!/usr/bin/env python3
"""
iPerf3 WebSocket Backend

Installation requirements:
    pip install websockets

Usage:
    python iperf3_backend.py

The server will listen on ws://localhost:8765
"""

import os
import time
import asyncio
import json
import subprocess
import websockets
from typing import Dict, Any


async def run_ping(server: str, interface: str, websocket):
    process = await asyncio.create_subprocess_shell(
        f"ping -I {interface} -c 10 {server} -q -i 0.1 | jc --ping",
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE
    )
    line = await process.stdout.readline()
    data = json.loads(line)
    with open(f"logs/{interface}-ping.json", "a") as f:
        data["timestamp"] = time.time()
        f.write(json.dumps(data) + "\n")


async def run_iperf3(server: str, interface: str, direction: str, websocket):
    """
    Run iperf3 test for a specific interface and direction.

    Args:
        server: iperf3 server address
        interface: network interface name
        direction: 'upload' or 'download'
        websocket: WebSocket connection to send updates
    """
    # Notify client that test is starting
    await websocket.send(json.dumps({
        'type': 'test_start',
        'interface': interface,
        'direction': direction
    }))

    try:
        username, password = open("/etc/iperf/auth").read().strip().split(":")
        os.putenv("IPERF3_PASSWORD", password)
        # Build iperf3 command
        cmd = [
            'iperf3',
            '-c', server,
            '--json-stream',
            "--username", username,
            "--rsa-public-key-path", "/etc/iperf/public.pem"
        ]

        # Add interface binding
        cmd.extend(['--bind-dev', interface])

        # For download test, use reverse mode
        if direction == 'download':
            cmd.append('-R')

        # Start iperf3 process
        process = await asyncio.create_subprocess_exec(
            *cmd,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE
        )

        last_speed = 0

        # Read output line by line
        while True:
            line = await process.stdout.readline()
            if not line:
                break

            try:
                # Parse JSON line
                data = json.loads(line.decode('utf-8').strip())

                # Extract bits_per_second from the JSON
                if data["event"] == "interval":
                    bits_per_second = data['data']['streams'][0].get('bits_per_second', 0)
                    last_speed = bits_per_second

                    # Send progress update
                    await websocket.send(json.dumps({
                        'type': 'progress',
                        'interface': interface,
                        'direction': direction,
                        'bits_per_second': bits_per_second
                    }))

                # Check for end of test
                elif data["event"] == "end":
                    if 'sum_received' in data['data']:
                        last_speed = data['data']['sum_received'].get('bits_per_second', last_speed)
                    elif 'sum_sent' in data['data']:
                        last_speed = data['data']['sum_sent'].get('bits_per_second', last_speed)
                    with open(f"logs/{interface}-{direction}.json", "a") as f:
                        data["timestamp"] = time.time()
                        f.write(json.dumps(data) + "\n")

                elif data["event"] == "error":
                    await websocket.send(json.dumps({
                        'type': 'error',
                        'interface': interface,
                        'direction': direction,
                        'message': data["data"],
                    }))

            except json.JSONDecodeError:
                # Skip non-JSON lines
                continue
            except websockets.exceptions.ConnectionClosed:
                break
            except Exception as e:
                print(f"Error parsing iperf3 output: {e}")
                continue

        # Wait for process to complete
        await process.wait()

        # Check for errors
        if process.returncode != 0:
            stderr = await process.stderr.read()
            error_msg = stderr.decode('utf-8')
            print(f"iperf3 error: {error_msg}")
            await websocket.send(json.dumps({
                'type': 'error',
                'interface': interface,
                'direction': direction,
                'message': f"Test failed: {error_msg[:100]}"
            }))
            return 0

        # Send completion message
        await websocket.send(json.dumps({
            'type': 'test_complete',
            'interface': interface,
            'direction': direction,
            'bits_per_second': last_speed
        }))

        return last_speed

    except websockets.exceptions.ConnectionClosed:
        pass

    except Exception as e:
        print(f"Error running iperf3: {e}")
        await websocket.send(json.dumps({
            'type': 'error',
            'interface': interface,
            'direction': direction,
            'message': str(e)
        }))
        return 0


async def handle_client(websocket, path):
    """Handle WebSocket client connection."""
    try:
        async for message in websocket:
            data = json.loads(message)

            if data.get('action') == 'start':
                server = data.get('server')
                interfaces = data.get('interfaces', [])

                if not server:
                    await websocket.send(json.dumps({
                        'type': 'error',
                        'message': 'No server specified'
                    }))
                    continue

                # Run tests consecutively for each interface
                for interface in interfaces:
                    # Download test
                    await run_iperf3(server, interface, 'download', websocket)

                    # Small delay between tests
                    await asyncio.sleep(0.2)

                    # Upload test
                    await run_iperf3(server, interface, 'upload', websocket)

                    await asyncio.sleep(0.2)

                    await run_ping(server, interface, websocket)

                    # Small delay before next interface
                    await asyncio.sleep(0.2)

                # All tests complete
                await websocket.send(json.dumps({
                    'type': 'all_complete'
                }))

    except websockets.exceptions.ConnectionClosed:
        pass
    except Exception as e:
        print(f"Error handling client: {e}")
        try:
            await websocket.send(json.dumps({
                'type': 'error',
                'message': str(e)
            }))
        except:
            pass


async def main():
    """Start the WebSocket server."""
    print("Starting iPerf3 WebSocket server on ws://localhost:8765")
    print("Make sure iperf3 is installed and available in your PATH")

    async with websockets.serve(handle_client, "0.0.0.0", 8765):
        await asyncio.Future()  # Run forever


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\nServer stopped")
