"""Render a namespaced Kubernetes List to stdout. Never contacts a cluster."""
import argparse
import hashlib
import ipaddress
import json
from pathlib import Path
import urllib.parse
import observer

NAME = "infershift-observer"
NS = "infershift-observe"


def render(conf, image):
    if set(conf) != set("cluster pool engine job expected prometheus prometheus_cidr dns_cidr".split()):
        raise ValueError("configuration contains unexpected or missing fields, keep credentials in a Secret")
    observer.settings(conf)
    port = urllib.parse.urlsplit(conf["prometheus"]).port or 443
    for k in ["prometheus_cidr","dns_cidr"]:
        ip = ipaddress.ip_network(conf[k])
        if ip.prefixlen != ip.max_prefixlen:
            raise ValueError("use one /32 or /128 address for "+k)
    label = {"app.kubernetes.io/name":NAME}
    selector = {"matchLabels":label}

    def item(api, kind, spec=None):
        v = {"apiVersion":api,"kind":kind,"metadata":{"namespace":NS,"name":NAME,"labels":label}}
        if spec is not None:
            v["spec"] = spec
        return v

    cm = item("v1","ConfigMap")
    cm["data"] = {"observer.py":Path(__file__).with_name("observer.py").read_text(),
                  "config.json":json.dumps(conf,sort_keys=True)}
    checksum = hashlib.sha256(json.dumps(cm["data"],sort_keys=True).encode()).hexdigest()[:12]
    cm["metadata"]["name"] = NAME+"-"+checksum
    cm["immutable"] = True
    probe = {"exec":{"command":["python3","-c",
             "import os,time,sys;sys.exit(int(time.time()-os.stat('/tmp/tick').st_mtime>95))"]},
             "periodSeconds":15,"timeoutSeconds":4,"failureThreshold":3}
    container = {"name":"observer","image":image,"command":["python3","-B","/app/observer.py"],
        "resources":{"requests":{"cpu":"100m","memory":"96Mi"},"limits":{"cpu":"1","memory":"256Mi"}},
        "securityContext":{"readOnlyRootFilesystem":True,"allowPrivilegeEscalation":False,
                           "capabilities":{"drop":["ALL"]}},
        "volumeMounts":[{"mountPath":p,"name":n,"readOnly":n!="tmp"}
                        for p,n in [("/app","app"),("/credentials","reader"),("/tmp","tmp")]],
        "readinessProbe":probe,"livenessProbe":dict(probe,initialDelaySeconds=50)}
    pod = {"automountServiceAccountToken":False, "enableServiceLinks":False,
           "securityContext":{"runAsNonRoot":True,"runAsUser":10001,"runAsGroup":10001,
                              "fsGroup":10001,"seccompProfile":{"type":"RuntimeDefault"}},
           "containers":[container],"volumes":[{"name":"app","configMap":{"name":cm["metadata"]["name"]}},
               {"name":"reader","secret":{"secretName":"prom-reader","defaultMode":288}},
               {"name":"tmp","emptyDir":{"sizeLimit":"8Mi"}}],
           "topologySpreadConstraints":[{"topologyKey":"topology.kubernetes.io/zone","maxSkew":1,
                      "minDomains":3,"whenUnsatisfiable":"DoNotSchedule","labelSelector":selector}],
           "affinity":{"podAntiAffinity":{"requiredDuringSchedulingIgnoredDuringExecution":[
               {"topologyKey":"kubernetes.io/hostname","labelSelector":selector}]}}}
    dep = item("apps/v1","Deployment",{"replicas":3,"selector":selector,"minReadySeconds":5,
              "strategy":{"type":"RollingUpdate","rollingUpdate":{"maxUnavailable":1,"maxSurge":0}},
              "template":{"metadata":{"labels":label},"spec":pod}})
    pdb = item("policy/v1","PodDisruptionBudget",{"minAvailable":2,"selector":selector})
    net = item("networking.k8s.io/v1","NetworkPolicy",{"podSelector":selector,
        "policyTypes":["Ingress","Egress"],"ingress":[],
        "egress":[{"to":[{"ipBlock":{"cidr":conf["prometheus_cidr"]}}],
                   "ports":[{"protocol":"TCP","port":port}]},
                  {"to":[{"ipBlock":{"cidr":conf["dns_cidr"]}}],
                   "ports":[{"protocol":p,"port":53} for p in ("UDP","TCP")]}]})
    role = item("rbac.authorization.k8s.io/v1","Role")
    role["rules"] = [{"apiGroups":[""],"resources":["pods"],"verbs":["get","list"]},
                     {"apiGroups":[""],"resources":["pods/log"],"verbs":["get"]}]
    return {"apiVersion":"v1","kind":"List","items":[cm,net,pdb,role,dep]}


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("config")
    ap.add_argument("--image",default="python:3.12-slim")
    args = ap.parse_args()
    print(json.dumps(render(json.loads(Path(args.config).read_text()),args.image),indent=2))
