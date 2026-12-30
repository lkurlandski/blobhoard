# cmp.sh STORE DATASET SCALE WORKERS PARTS_PER_RUN VARIANT...: each variant three times, rotating, on different parts
export STORE=$1; d=$2; sc=$3; w=$4; k=$5; shift 5; v=("$@"); n=${#v[@]}; o=$(mktemp -p $S); i=0
for r in 0 1 2; do for ((j=0;j<n;j++)); do x=${v[$(((j+r)%n))]}; PYTHONPATH=$S/v/$x timeout 60 $P subset.py $d $sc $w $(for ((q=0;q<k;q++)); do echo $(((i+q)%PARTS)); done) >> $o 2>&1; i=$((i+k)); done; done
echo "$d w=$w 1/$PARTS"; awk '/MiB/{a[$1]=a[$1]" "$5;next}{print}END{for(k in a){n=split(a[k],x," ");asort(x);printf "  %-10s median %5d  [%d-%d] n=%d\n",k,x[int((n+1)/2)],x[1],x[n],n}}' $o; rm $o
