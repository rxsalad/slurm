export WORK=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)    # = env.sh 所在目录
export REGION=nyc2 TAG=rs-test
export VPC=9e47a3ea-b74e-48cd-94a5-cb505cbc90b5
export SSHKEY=55531023
export HEAD_NAME=rs-nyc2-0
export CPU_NAMES="rs-nyc2-8vcpu-1 rs-nyc2-8vcpu-2 rs-nyc2-8vcpu-3"
export GPU_NAMES="rs-nyc2-h100x1-1 rs-nyc2-h100x1-2 rs-nyc2-h100x1-3"
export COMPUTE_NAMES="$CPU_NAMES $GPU_NAMES"
export ALL_NAMES="$HEAD_NAME $COMPUTE_NAMES"
export DBPASS=${DBPASS:-slurm2026}      # 测试值；生产请换强密码（见第 7 节）

# $SSH：带 -n，普通单条命令、以及管道的发送侧；$SSHI：不带 -n，仅用于需要给远端喂 stdin 的一侧（管道接收侧 / heredoc）
export SSH="ssh -n -o BatchMode=yes -o ConnectTimeout=8 -o StrictHostKeyChecking=accept-new"
export SSHI="ssh -o BatchMode=yes -o ConnectTimeout=8 -o StrictHostKeyChecking=accept-new"

# 按名字查 IP（droplet 创建后才有）
pub()  { doctl compute droplet list --tag-name $TAG --format Name,PublicIPv4  --no-header | awk -v n="$1" '$1==n{print $2}'; }
priv() { doctl compute droplet list --tag-name $TAG --format Name,PrivateIPv4 --no-header | awk -v n="$1" '$1==n{print $2}'; }
ips()  { for n in "$@"; do pub "$n"; done | tr '\n' ' '; }
export HEAD=$(pub $HEAD_NAME)
export CPU_NODES=$(ips $CPU_NAMES)
export GPU_NODES=$(ips $GPU_NAMES)
export COMPUTE="$CPU_NODES $GPU_NODES"      # 所有跑作业的节点（公网 IP）
export ALL="$HEAD $COMPUTE"                 # 全部 7 台（公网 IP）

# NFS 挂载信息（给定的输入）
export NFS_HOST=10.100.0.12
export NFS_PATH=/35310957/d0effffa-7098-4ee2-a498-80810845ea0a
