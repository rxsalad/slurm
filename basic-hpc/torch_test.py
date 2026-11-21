import torch, time
a = torch.randn(2000, 2000); b = torch.randn(2000, 2000)
t0 = time.time(); c = a @ b; dt = time.time() - t0
print(f"torch {torch.__version__} | matmul 2000x2000: {dt:.2f}s | sum={c.sum().item():.1f}")
