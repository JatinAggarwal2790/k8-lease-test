# app.py - FastAPI app with Kubernetes Lease-based leader election
from fastapi import FastAPI, HTTPException
from fastapi.responses import JSONResponse
from kubernetes import client, config
from kubernetes.client.rest import ApiException
from datetime import datetime, timezone
import time
import os
import uuid
from typing import Dict, Any
import logging

app = FastAPI()
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

# Config
LEASE_NAME = "app-leader-lease"
LEASE_NAMESPACE = os.environ.get("POD_NAMESPACE", "default")
POD_NAME = os.environ.get("POD_NAME", f"pod-{uuid.uuid4().hex[:8]}")
HOLDER_IDENTITY_LABEL = "leader-identity"

class LeaderElector:
    def __init__(self):
        try:
            # Try to load in-cluster configuration
            config.load_incluster_config()
            logger.info("Loaded in-cluster Kubernetes configuration.")
        except config.ConfigException:
            # Fall back to local kubeconfig
            config.load_kube_config()
            logger.info("Loaded local Kubernetes configuration.")
        self.coordination_api = client.CoordinationV1Api()
        self.core_api = client.CoreV1Api()
        self.lease_ns = LEASE_NAMESPACE
        self.is_leader = False


    def get_leader_identity(self) -> str:
        """Get current lease holder identity"""
        try:
            lease = self.coordination_api.read_namespaced_lease(
                name=LEASE_NAME, namespace=self.lease_ns
            )
            return lease.spec.holder_identity or ""
        except ApiException as e:
            logger.error(f"Failed to get leader identity: {e}")
            return ""

    def acquire_or_renew_lease(self) -> bool:
        """Acquire lease if available, renew if already holder"""
        try:
            current_leader = self.get_leader_identity()
            if current_leader == POD_NAME:
                # Renew existing lease
                lease = self.coordination_api.read_namespaced_lease(
                    name=LEASE_NAME, namespace=self.lease_ns
                )
                lease.spec.renew_time = datetime.now(timezone.utc).isoformat()
                self.coordination_api.patch_namespaced_lease(
                    name=LEASE_NAME, namespace=self.lease_ns, body=lease
                )
                self.is_leader = True
                logger.info(f"Lease renewed by {POD_NAME}")
                return True

            if not current_leader:
                # Try to acquire lease
                lease_body = client.V1Lease(
                    api_version="coordination.k8s.io/v1",
                    kind="Lease",
                    metadata=client.V1ObjectMeta(name=LEASE_NAME),
                    spec=client.V1LeaseSpec(
                        holder_identity=POD_NAME,
                        acquire_time=datetime.now(timezone.utc).isoformat(),
                        renew_time=datetime.now(timezone.utc).isoformat(),
                        lease_duration_seconds=300 
                    )
                )
                self.coordination_api.create_namespaced_lease(
                    namespace=self.lease_ns, body=lease_body
                )
                self.is_leader = True
                logger.info(f"Lease acquired by {POD_NAME}")
                return True
            else:
                logger.info(f"Lease held by {current_leader}, waiting...")
                self.is_leader = False
                return False
        except ApiException as e:
            logger.error(f"Lease operation failed: {e}")
            self.is_leader = False
            return False

    def release_lease(self):
        """Release the lease when shutting down"""
        try:
            lease = self.coordination_api.read_namespaced_lease(
                name=LEASE_NAME, namespace=self.lease_ns
            )
            if lease.spec.holder_identity == POD_NAME:
                lease.spec.holder_identity = None
                self.coordination_api.patch_namespaced_lease(
                    name=LEASE_NAME, namespace=self.lease_ns, body=lease
                )
                logger.info(f"Lease released by {POD_NAME}")
        except ApiException as e:
            logger.error(f"Failed to release lease: {e}")

elector = LeaderElector()

@app.on_event("startup")
async def startup_event():
    """Attempt to become leader on startup"""
    elector.acquire_or_renew_lease()

@app.on_event("shutdown")
async def shutdown_event():
    """Release the lease on shutdown"""
    elector.release_lease()

@app.get("/health")
async def liveness():
    """Always pass - keeps pod alive"""
    return {"status": "healthy"}

@app.get("/ready")
async def readiness():
    """Pass only if leader (has lease)"""
    if not elector.is_leader:
        elector.acquire_or_renew_lease()  # Try to get/renew lease

    if elector.is_leader:
        return {"status": "ready", "leader": POD_NAME}
    raise HTTPException(status_code=503, detail="Not leader")

@app.get("/")
async def root():
    """Main endpoint - only leader serves traffic"""
    if not elector.is_leader:
        raise HTTPException(status_code=503, detail="Not leader")
    return {"message": "Hello from leader pod!", "leader": POD_NAME, "pod": POD_NAME}

@app.get("/leader-status")
async def leader_status():
    """Debug endpoint"""
    current_leader = elector.get_leader_identity()
    return {
        "current_leader": current_leader,
        "this_pod": POD_NAME,
        "is_leader": elector.is_leader
    }

if __name__ == "__main__":
    import uvicorn
    uvicorn.run(app, host="0.0.0.0", port=8180)