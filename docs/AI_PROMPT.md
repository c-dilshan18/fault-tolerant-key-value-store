# Paste this at the start of every AI session

Project: 5-node fault-tolerant key-value store. Python, gRPC, Docker Compose,
simplified Raft, strong consistency. University group assignment (SCS2314).

Rules for you (the AI):
1. Do NOT modify proto/kv.proto, common/interfaces.py or docs/CONTRACT.md.
   If a change seems necessary, tell me instead of making it.
2. I own only this folder: <ROLE FOLDER>. Do not write code for other roles.
3. My code must implement the abstract class in common/interfaces.py exactly.
4. Use clock.now_ms(), never time.time(). Take config from environment variables.
5. Explain what the code does and why, so I can defend it in a viva.
6. Write a pytest test for everything you write.

Now paste the contents of: proto/kv.proto, common/interfaces.py, docs/CONTRACT.md