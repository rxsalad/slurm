#!/bin/bash
# 用法: bash <本文件所在目录>/verify-cluster.sh（env.sh 按本脚本自身位置找，不依赖当前目录）
source "$(dirname "$0")/env.sh"
CPU_TORCH="2.15.0+cpu False"; GPU_TORCH="2.15.0+cu132 True"
ok=0; bad=0
chk() {   # chk <描述> <期望> <实际>
  local got; got=$(printf '%s' "$3" | tr -s ' \n' ' ' | sed 's/^ //; s/ *$//')
  if [ "$got" = "$2" ]; then echo "PASS  $1"; ok=$((ok+1)); else echo "FAIL  $1   期望[$2] 实际[$got]"; bad=$((bad+1)); fi; }
on() { $SSH root@"$1" "$2" 2>&1; }

for n in $ALL_NAMES; do
  ip=$(pub $n)
  chk "$n 主机名" "$n" "$(on $ip hostname)"
  chk "$n munge/chrony active" "active active" "$(on $ip 'systemctl is-active munge chrony')"
  chk "$n NFS 500G" "500G" "$(on $ip 'ls /mnt/rs-nyc2-slurm >/dev/null; df -h --output=size /mnt/rs-nyc2-slurm | tail -1 | tr -d " "')"
  chk "$n hosts 7 行" "7" "$(on $ip 'grep -cE "^10\.100\.0\.[0-9]+ +rs-nyc2-" /etc/hosts')"
  chk "$n slurm 版本" "slurm-wlm 23.11.4" "$(on $ip '(slurmctld -V 2>/dev/null || slurmd -V)')"
  chk "$n rshue UID" "1001" "$(on $ip 'id -u rshue')"
done
chk "head 服务" "active active active" "$(on $HEAD 'systemctl is-active mariadb slurmdbd slurmctld')"
for ip in $COMPUTE; do chk "$ip slurmd active" "active" "$(on $ip 'systemctl is-active slurmd')"; done

chk "slurm.conf 7 台一致" "1" "$(for ip in $ALL; do on $ip 'md5sum < /etc/slurm/slurm.conf'; done | sort -u | wc -l)"
chk "cgroup.conf 7 台一致" "1" "$(for ip in $ALL; do on $ip 'md5sum < /etc/slurm/cgroup.conf'; done | sort -u | wc -l)"
chk "munge.key 7 台一致" "1" "$(for ip in $ALL; do on $ip 'md5sum < /etc/munge/munge.key'; done | sort -u | wc -l)"
chk "gres.conf 仅 head+GPU" "yes yes yes yes no no no" "$(for ip in $HEAD $GPU_NODES $CPU_NODES; do on $ip 'test -f /etc/slurm/gres.conf && echo yes || echo no'; done)"
chk "slurmdbd.conf 权限" "600 slurm:slurm" "$(on $HEAD 'stat -c "%a %U:%G" /etc/slurm/slurmdbd.conf')"
chk "MUNGE 跨节点验票 6/6" "6" "$(for ip in $COMPUTE; do $SSH root@$HEAD 'munge -n' | $SSHI root@$ip 'unmunge | grep -c "Success (0)"'; done | awk '{s+=$1} END{print s}')"

chk "sinfo 6 节点 idle" "6" "$(on $HEAD 'sinfo -h -N -t idle | wc -l')"
chk "Constrain 三项" "ConstrainCores = yes ConstrainDevices = yes ConstrainRAMSpace = yes" "$(on $HEAD 'scontrol show config | grep -E "^Constrain(Cores|Devices|RAMSpace)"')"
chk "disable_send_gids" "LaunchParameters = disable_send_gids" "$(on $HEAD 'scontrol show config | grep ^LaunchParameters')"
chk "会计表名带集群前缀" "rs-nyc2-hpc_job_table" "$(on $HEAD 'mysql -N -e "SHOW TABLES FROM slurm_acct_db" | grep job_table')"
chk "srun 跨 3 个 CPU 节点" "rs-nyc2-8vcpu-1 rs-nyc2-8vcpu-2 rs-nyc2-8vcpu-3" "$(on $HEAD 'srun -p cpu -N3 -n3 hostname | sort')"
chk "GPU 作业见 1 块 H100" "GPU 0: NVIDIA H100 80GB HBM3" "$(on $HEAD 'srun -p gpu --gpus=1 nvidia-smi -L | sed "s/ (UUID.*//"')"
chk "未申请 GPU 看不到卡" "No devices found." "$(on $HEAD 'srun -p gpu -N1 nvidia-smi -L')"

for n in $CPU_NAMES; do chk "$n torch" "$CPU_TORCH" "$(on $(pub $n) 'python3 -c "import torch; print(torch.__version__, torch.cuda.is_available())"')"; done
for n in $GPU_NAMES; do chk "$n torch" "$GPU_TORCH" "$(on $(pub $n) 'python3 -c "import torch; print(torch.__version__, torch.cuda.is_available())"')"; done

chk "rshue 登录 head" "rshue" "$($SSH rshue@$HEAD whoami 2>&1)"
chk "rshue 作业里有 docker 组" "1" "$($SSH rshue@$HEAD 'srun -p gpu --gpus=1 sh -c "id -nG | grep -c docker"' 2>&1)"
chk "rshue 的 NFS 目录属主" "rshue" "$($SSH rshue@$HEAD 'stat -c %U /mnt/rs-nyc2-slurm/rshue' 2>&1)"

echo; echo "PASS=$ok FAIL=$bad"; [ "$bad" -eq 0 ]
