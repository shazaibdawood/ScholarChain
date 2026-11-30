import hashlib
import importlib.util
import json
import shutil
import tempfile
import unittest
from datetime import datetime, timezone, timedelta
from pathlib import Path
from unittest.mock import patch

HERE=Path(__file__).parent
FROZEN_SOURCE_ROOT=Path('C:/s6lc261114/target/runtime-activation-successor-20261124-02/next-preflight/secret-bootstrap-owner-v2/private-operator-ca-source')
OPERATOR_PATHS=('scripts/phase14/operations.py','scripts/phase14/private_linux.py','scripts/phase14/private_operator_launch.py','scripts/phase14/private_operator_worker.py')
spec=importlib.util.spec_from_file_location('publisher_v16_candidate',HERE/'ecr_publish_candidate.py')
mod=importlib.util.module_from_spec(spec); spec.loader.exec_module(mod)
SDK_POINTER=mod.SDK_RESOLVER_POINTER

class PublisherV16Tests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory(prefix="sc-pub-v12-"); self.base=Path(self.tmp.name); self.root=self.base/'checkout'; self.task=self.root/mod.TASK_EVIDENCE_REL; self.task.mkdir(parents=True)
        self.source=self.root/'scripts'/'phase14'/'ecr_publish.py'; self.source.parent.mkdir(parents=True); shutil.copyfile(HERE/'ecr_publish_candidate.py',self.source); self.context_helper=self.root/'scripts'/'phase12'/'windows-runtime-context.py'; self.context_helper.parent.mkdir(parents=True,exist_ok=True); shutil.copyfile(Path(r'C:/s6lc261114/target/runtime-activation-successor-20261124-02/next-preflight/runtime-integration-completion-owner/composed-source-v8-plan/scripts/phase12/windows-runtime-context.py'),self.context_helper); self.old_file=mod.__file__; mod.__file__=str(self.source)
        self.git=self.base/'git.exe'; self.git.write_bytes(b'fake git'); self.commit='a'*40; self.tree='b'*40
        self.now=datetime.now(timezone.utc).isoformat()
        self.runtime_root=self.task/'operator-runtime-source'
        for rel in (*OPERATOR_PATHS,'scripts/phase14/private_operator_source_manifest.json'):
            dest=self.runtime_root.joinpath(*rel.split('/')); dest.parent.mkdir(parents=True,exist_ok=True); shutil.copyfile(FROZEN_SOURCE_ROOT.joinpath(*rel.split('/')),dest)
        self.manifest=self._manifest()
    def tearDown(self): mod.__file__=self.old_file; self.tmp.cleanup()


    def _index(self,leaf):
        body={'schemaVersion':2,'mediaType':'application/vnd.oci.image.index.v1+json','manifests':[{'mediaType':'application/vnd.oci.image.manifest.v1+json','digest':leaf,'size':4094,'platform':{'architecture':'amd64','os':'linux'}}]}
        b=json.dumps(body,separators=(',',':')).encode(); return 'sha256:'+hashlib.sha256(b).hexdigest(),leaf
    def _app_release(self):
        image,leaf=self._index('sha256:'+'3'*64); commit='5'*40; content='7'*64
        path=self.task/'app-production-manifest.json'; labels={'org.opencontainers.image.revision':commit,'io.scholarchain.candidate-content-sha256':content}
        path.write_text(json.dumps({'sourceCommit':commit,'candidateContentSha256':content,'productionImage':{'imageId':image,'labels':labels}},sort_keys=True)); mh=mod.sha(path)
        qpath=self.task/'app-qualification.json'; q={'schema':mod.QUALIFICATION_SCHEMA,'status':'HUMAN_ACCEPTED_QUALIFIED','imageKind':'app','profile':mod.NATIVE_PROFILE,'sourceManifestSha256':mh,'sourceCommit':commit,'candidateContentSha256':content,'imageIndexDigest':image,'platformLeafDigest':leaf,'acceptedBy':'synthetic fixture only','acceptedUtc':self.now}; qpath.write_text(json.dumps(q,sort_keys=True))
        descriptor_path=self.task/'embedding-provider-descriptor.json'; shutil.copyfile(Path(r'C:/s6lc261114/target/runtime-activation-successor-20261124-02/next-preflight/BEDROCK-TITAN-V2-512-DESCRIPTOR.json'),descriptor_path)
        return {'profile':mod.NATIVE_PROFILE,'imageId':image,'sourceCommit':commit,'candidateContentSha256':content,'platformDigest':leaf,'sourceManifestPath':str(path),'sourceManifestSha256':mh,'qualificationPath':str(qpath),'qualificationSha256':mod.sha(qpath),'immutableTag':'app-v7','modelDescriptor':{'kind':'embedding-provider-descriptor','sha256':mod.NATIVE_DESCRIPTOR_SHA256,'path':str(descriptor_path),'descriptor':json.loads(json.dumps(mod.NATIVE_DESCRIPTOR))}}
    def _operator_release(self,app):
        image,leaf=self._index('sha256:'+'4'*64); commit='6'*40; tree='7'*40; aws='8'*64; git='9'*64
        runtime_manifest=self.runtime_root/'scripts'/'phase14'/'private_operator_source_manifest.json'; runtime_sha=mod.sha(runtime_manifest)
        base=f'123456789012.dkr.ecr.us-east-2.amazonaws.com/app/runtime@{app["imageId"]}'
        labels={'io.scholarchain.runtime-kind':'private-phase15-operator','io.scholarchain.operator.source-commit':commit,'io.scholarchain.operator.source-tree':tree,'io.scholarchain.operator.source-content-sha256':mod.OPERATOR_RUNTIME_CONTENT_SHA256,'io.scholarchain.operator.aws-cli-sha256':aws,'io.scholarchain.operator.git-sha256':git,'io.scholarchain.operator.base-app-image':base}
        image_manifest={'schema':'scholarchain.private-phase15-operator-image-manifest.v1','imageKind':'operator','sourceCommit':commit,'sourceTree':tree,'runtimeSourceManifestSha256':runtime_sha,'runtimeSourceContentSha256':mod.OPERATOR_RUNTIME_CONTENT_SHA256,'awsCliSha256':aws,'gitSha256':git,'baseAppImage':base,'imageIndexDigest':image,'platformLeafDigest':leaf,'labels':labels}
        ipath=self.task/'operator-image-manifest.json'; ipath.write_text(json.dumps(image_manifest,sort_keys=True))
        q={'schema':mod.OPERATOR_QUALIFICATION_SCHEMA,'status':'HUMAN_ACCEPTED_QUALIFIED','profile':'private-phase15-operator','sourceManifestSha256':runtime_sha,'sourceContentSha256':mod.OPERATOR_RUNTIME_CONTENT_SHA256,'sourceCommit':commit,'sourceTree':tree,'awsCliSha256':aws,'gitSha256':git,'baseAppImage':base,'imageIndexDigest':image,'platformLeafDigest':leaf,'acceptedBy':'synthetic fixture only','acceptedUtc':self.now}
        qpath=self.task/'operator-image-qualification.json'; qpath.write_text(json.dumps(q,sort_keys=True))
        return {'imageId':image,'platformDigest':leaf,'immutableTag':'operator-v7','sourceCommit':commit,'sourceTree':tree,'runtimeSourceRoot':str(self.runtime_root),'runtimeSourceManifestPath':str(runtime_manifest),'runtimeSourceManifestSha256':runtime_sha,'runtimeSourceContentSha256':mod.OPERATOR_RUNTIME_CONTENT_SHA256,'awsCliSha256':aws,'gitSha256':git,'baseAppImage':base,'imageManifestPath':str(ipath),'imageManifestSha256':mod.sha(ipath),'qualificationPath':str(qpath),'qualificationSha256':mod.sha(qpath)}
    def _operator_v3_release(self):
        material=Path(r'C:/s6lc261114/target/private-loader-inventory-composition-owner-20261126-01/materialization')
        runtime_root=self.base/'runtime-v3'; manifest_src=material/'scripts'/'phase14'/'private_operator_source_manifest.json'; (runtime_root/'scripts'/'phase14').mkdir(parents=True,exist_ok=True); shutil.copyfile(manifest_src,runtime_root/'scripts'/'phase14'/'private_operator_source_manifest.json')
        inventory=json.loads(manifest_src.read_text())
        for row in inventory['files']:
            src=material.joinpath(*row['path'].split('/')); dst=runtime_root.joinpath(*row['path'].split('/')); dst.parent.mkdir(parents=True,exist_ok=True); shutil.copyfile(src,dst)
        app={'profile':mod.NATIVE_PROFILE,'sourceCommit':mod.OPERATOR_RUNTIME_V3_APP_BASE['sourceRevision'],'imageId':'sha256:'+mod.OPERATOR_RUNTIME_V3_APP_BASE['imageIndexDigest'],'platformDigest':'sha256:'+mod.OPERATOR_RUNTIME_V3_APP_BASE['imagePlatformDigest']}
        image,leaf=self._index('sha256:'+'c'*64); phase14='1'*40; phase15='2'*40; tree='3'*40; aws='4'*64; git='5'*64
        base=f'123456789012.dkr.ecr.us-east-2.amazonaws.com/app/runtime@{app["imageId"]}'
        labels={'io.scholarchain.runtime-kind':'private-phase15-operator','io.scholarchain.operator.source-commit':phase14,'io.scholarchain.operator.source-tree':tree,'io.scholarchain.operator.phase15-source-commit':phase15,'io.scholarchain.operator.source-manifest-sha256':mod.OPERATOR_RUNTIME_V3_MANIFEST_SHA256,'io.scholarchain.operator.source-content-sha256':mod.OPERATOR_RUNTIME_V3_CONTENT_SHA256,'io.scholarchain.operator.aws-cli-sha256':aws,'io.scholarchain.operator.git-sha256':git,'io.scholarchain.operator.base-app-image':base}
        image_manifest={'schema':'scholarchain.private-phase15-operator-image-manifest.v2','imageKind':'operator','sourceCommit':phase14,'sourceTree':tree,'phase15RuntimeSourceRevision':phase15,'runtimeSourceManifestSha256':mod.OPERATOR_RUNTIME_V3_MANIFEST_SHA256,'runtimeSourceContentSha256':mod.OPERATOR_RUNTIME_V3_CONTENT_SHA256,'applicationBase':mod.OPERATOR_RUNTIME_V3_APP_BASE,'awsCliSha256':aws,'gitSha256':git,'baseAppImage':base,'imageIndexDigest':image,'platformLeafDigest':leaf,'labels':labels}
        ipath=self.task/'operator-v3-image-manifest.json'; ipath.write_text(json.dumps(image_manifest,sort_keys=True))
        probe=self.task/'operator-v3-probe.json'; probe.write_text(json.dumps({'image':image})); review=self.task/'operator-v3-review.json'; review.write_text(json.dumps({'verdict':'PASS'}))
        request=self.task/'operator-v3-request.json'; request.write_text(json.dumps({'privateOperatorSourceCommit':phase14,'source':{'commit':phase15}}))
        decision=self.task/'operator-v3-decision.json'
        q={'schema':'scholarchain.coordinator-private-operator-qualification.v2','status':'COORDINATOR_ACCEPTED_QUALIFIED_UNDER_HUMAN_STANDING_AUTHORIZATION','profile':'private-phase15-operator','imageKind':'operator','sourceManifestSha256':mod.OPERATOR_RUNTIME_V3_MANIFEST_SHA256,'sourceContentSha256':mod.OPERATOR_RUNTIME_V3_CONTENT_SHA256,'sourceCommit':phase14,'sourceTree':tree,'phase15RuntimeSourceRevision':phase15,'candidateContentSha256':mod.OPERATOR_RUNTIME_V3_CONTENT_SHA256,'applicationBase':mod.OPERATOR_RUNTIME_V3_APP_BASE,'awsCliSha256':aws,'gitSha256':git,'baseAppImage':base,'imageIndexDigest':image,'platformLeafDigest':leaf,'productionProbePath':str(probe),'productionProbeSha256':mod.sha(probe),'restrictedReviewPath':str(review),'restrictedReviewSha256':mod.sha(review),'requestPath':str(request),'requestSha256':mod.sha(request),'decisionPath':str(decision),'decisionSha256':'0'*64,'authorityBasis':'HUMAN_STANDING_AUTHORIZATION_2026-11-25T17:50:54Z','acceptedUtc':self.now,'decisionRecordedUtc':self.now,'coordinatorDecisionTimeUtc':None}
        decision_data={'status':q['status'],'authorityBasis':q['authorityBasis'],'requestSha256':q['requestSha256'],'sourceManifestSha256':q['sourceManifestSha256'],'sourceCommit':phase14,'candidateContentSha256':q['candidateContentSha256'],'imageIndexDigest':image,'platformLeafDigest':leaf,'productionProbeSha256':q['productionProbeSha256'],'restrictedReviewSha256':q['restrictedReviewSha256'],'recordedUtc':self.now,'coordinatorDecisionTimeUtc':None,'personalHumanImageApproval':False,'personalHumanExactFutureHashApproval':False,'publicationAuthorized':False,'awsRuntimeOrDeploymentAuthorized':False,'finalPhaseHumanAcceptance':False,'sourceContentSha256':mod.OPERATOR_RUNTIME_V3_CONTENT_SHA256,'sourceTree':tree,'phase15RuntimeSourceRevision':phase15,'applicationBase':mod.OPERATOR_RUNTIME_V3_APP_BASE,'awsCliSha256':aws,'gitSha256':git,'baseAppImage':base}
        decision.write_text(json.dumps(decision_data,sort_keys=True)); q['decisionSha256']=mod.sha(decision); qpath=self.task/'operator-v3-qualification.json'; qpath.write_text(json.dumps(q,sort_keys=True))
        release={'imageId':image,'platformDigest':leaf,'immutableTag':'operator-v8','sourceCommit':phase14,'sourceTree':tree,'phase15RuntimeSourceRevision':phase15,'runtimeSourceRoot':str(runtime_root),'runtimeSourceManifestPath':str(runtime_root/'scripts'/'phase14'/'private_operator_source_manifest.json'),'runtimeSourceManifestSha256':mod.OPERATOR_RUNTIME_V3_MANIFEST_SHA256,'runtimeSourceContentSha256':mod.OPERATOR_RUNTIME_V3_CONTENT_SHA256,'awsCliSha256':aws,'gitSha256':git,'baseAppImage':base,'imageManifestPath':str(ipath),'imageManifestSha256':mod.sha(ipath),'qualificationPath':str(qpath),'qualificationSha256':mod.sha(qpath)}
        return app,release

    def _manifest(self):
        now=datetime.now(timezone.utc); app=self._app_release(); op=self._operator_release(app)
        return {'schema':mod.SCHEMA,'releaseMode':'NATIVE_BEDROCK_TITAN_V2_512','operatorSource':{'baseCommit':mod.HISTORICAL_BASE_COMMIT,'root':str(self.root),'commit':self.commit,'tree':self.tree,'clean':True,'logicalPath':'scripts/phase14/ecr_publish.py','publisherSha256':mod.sha(self.source)},'taskEvidenceRoot':str(self.task),'account':'123456789012','region':'us-east-2','appRelease':app,'operatorRelease':op,'repositories':{r:f'123456789012.dkr.ecr.us-east-2.amazonaws.com/app/{r}' for r in mod.ROLES},'docker':{},'aws':{'path':'C:/fake/aws.exe','sha256':'c'*64,'profile':'scholarchain-readiness','expectedRoleArn':'arn:aws:iam::123456789012:role/publisher','expectedPrincipalArn':'arn:aws:sts::123456789012:assumed-role/publisher/session-001','contextHelperPath':str(self.context_helper),'contextHelperSha256':mod.WINDOWS_CONTEXT_SHA256,'resolverPointerPath':str(SDK_POINTER),'resolverPointerSha256':mod.SDK_RESOLVER_POINTER_SHA256},'git':{},'requestSha256':'f'*64,'maximumRunCents':1200,'maximumImageBytes':400000000,'maximumDurationSeconds':600,'expectedCalls':{'dockerIndexInspect':2,'dockerPlatformInspect':2,'dockerTag':8,'dockerPush':8,'ecrRepositoryRead':7,'ecrManifestRead':8,'stsIdentityRead':1},'networkExposure':'DOCKER_AND_AWS_INTERNAL_HTTP_CALLS_AND_TRANSFER_BYTES_NOT_EXACTLY_BOUNDED; GROSS_COST_CEILING_AND_WALLTIME_REQUIRED','cost':{},'receiptPath':str(self.task/'receipt.json'),'journalPath':str(self.task/'journal.jsonl'),'notBeforeUtc':now.replace(microsecond=0).isoformat(),'expiresAtUtc':now.replace(microsecond=0).isoformat(),'appImmutableTag':app['immutableTag'],'operatorImmutableTag':op['immutableTag']}
    def _loader_release(self):
        acceptance={'schema':'scholarchain.coordinator-private-loader-artifact-acceptance.v1','status':'COORDINATOR_ACCEPTED_LOCAL_AUXILIARY_ARTIFACT','artifactKind':'private-storage-loader','sourceCommit':mod.PRIVATE_LOADER_SOURCE_COMMIT,'baseAppCommit':mod.PRIVATE_LOADER_BASE_APP_COMMIT,'baseAppImageId':mod.PRIVATE_LOADER_BASE_APP_INDEX,'imageIndexDigest':mod.PRIVATE_LOADER_INDEX,'platformLeafDigest':mod.PRIVATE_LOADER_LEAF,'driverJarSha256':mod.PRIVATE_LOADER_JAR,'entrypointSha256':mod.PRIVATE_LOADER_ENTRYPOINT,'classpathSha256':mod.PRIVATE_LOADER_CLASSPATH,'freezeManifestSha256':mod.PRIVATE_LOADER_FREEZE_SHA256,'artifactReviewSha256':mod.PRIVATE_LOADER_REVIEW_SHA256,'sourceAssociationSha256':mod.PRIVATE_LOADER_ASSOCIATION_SHA256}
        ap=self.task/'synthetic-loader-acceptance.json'; ap.write_text(json.dumps(acceptance,sort_keys=True))
        freeze=mod.PRIVATE_LOADER_FREEZE_PATH; review=mod.PRIVATE_LOADER_REVIEW_PATH; association=mod.PRIVATE_LOADER_ASSOCIATION_PATH
        return {'imageId':mod.PRIVATE_LOADER_INDEX,'platformDigest':mod.PRIVATE_LOADER_LEAF,'immutableTag':'loader-aux-03','sourceCommit':mod.PRIVATE_LOADER_SOURCE_COMMIT,'baseAppCommit':mod.PRIVATE_LOADER_BASE_APP_COMMIT,'baseAppImageId':mod.PRIVATE_LOADER_BASE_APP_INDEX,'driverJarSha256':mod.PRIVATE_LOADER_JAR,'entrypointSha256':mod.PRIVATE_LOADER_ENTRYPOINT,'classpathSha256':mod.PRIVATE_LOADER_CLASSPATH,'freezeManifestPath':str(freeze),'freezeManifestSha256':mod.PRIVATE_LOADER_FREEZE_SHA256,'artifactReviewPath':str(review),'artifactReviewSha256':mod.PRIVATE_LOADER_REVIEW_SHA256,'sourceAssociationPath':str(association),'sourceAssociationSha256':mod.PRIVATE_LOADER_ASSOCIATION_SHA256,'coordinatorAcceptancePath':str(ap),'coordinatorAcceptanceSha256':mod.sha(ap)}
    def _loader_manifest(self):
        m=self._manifest(); app=m['appRelease']; app['imageId']=mod.PRIVATE_LOADER_BASE_APP_INDEX; app['sourceCommit']=mod.PRIVATE_LOADER_BASE_APP_COMMIT; app['candidateContentSha256']='7'*64
        ap=Path(app['sourceManifestPath']); ap.write_text(json.dumps({'sourceCommit':app['sourceCommit'],'candidateContentSha256':app['candidateContentSha256'],'productionImage':{'imageId':app['imageId'],'labels':{'org.opencontainers.image.revision':app['sourceCommit'],'io.scholarchain.candidate-content-sha256':app['candidateContentSha256']}}},sort_keys=True)); app['sourceManifestSha256']=mod.sha(ap)
        qpath=Path(app['qualificationPath']); q=json.loads(qpath.read_text()); q.update({'sourceManifestSha256':app['sourceManifestSha256'],'sourceCommit':app['sourceCommit'],'candidateContentSha256':app['candidateContentSha256'],'imageIndexDigest':app['imageId'],'platformLeafDigest':app['platformDigest']}); qpath.write_text(json.dumps(q,sort_keys=True)); app['qualificationSha256']=mod.sha(qpath)
        op=m['operatorRelease']; base=f"123456789012.dkr.ecr.us-east-2.amazonaws.com/app/runtime@{app['imageId']}"; op['baseAppImage']=base
        ip=Path(op['imageManifestPath']); im=json.loads(ip.read_text()); im['baseAppImage']=base; im['labels']['io.scholarchain.operator.base-app-image']=base; ip.write_text(json.dumps(im,sort_keys=True)); op['imageManifestSha256']=mod.sha(ip)
        oq=Path(op['qualificationPath']); q=json.loads(oq.read_text()); q['baseAppImage']=base; oq.write_text(json.dumps(q,sort_keys=True)); op['qualificationSha256']=mod.sha(oq)
        m['schema']=mod.LOADER_SCHEMA; m['loaderRelease']=self._loader_release(); m['loaderImmutableTag']='loader-aux-03'; m['expectedCalls']={'dockerIndexInspect':3,'dockerPlatformInspect':3,'dockerTag':9,'dockerPush':9,'ecrRepositoryRead':7,'ecrManifestRead':9,'stsIdentityRead':1}; return m
    def fake_git(self, mode='ok'):
        def run(argv,**kwargs):
            args=argv[argv.index('-C')+2:]
            if args==['rev-parse','--show-toplevel']: out=str((self.base/'wrong').resolve() if mode=='root' else self.root.resolve())
            elif args==['rev-parse','--verify','HEAD']: out=('c'*40 if mode=='commit' else self.commit)
            elif args==['rev-parse','HEAD^{tree}']: out=self.tree
            elif args==['status','--porcelain','--untracked-files=normal']: out=' M x' if mode=='dirty' else ''
            elif args==['cat-file','blob',self.commit+':scripts/phase14/ecr_publish.py']: return type('P',(),{'returncode':0,'stdout':b'bad' if mode=='blob' else self.source.read_bytes(),'stderr':b''})()
            else: raise AssertionError(args)
            return type('P',(),{'returncode':0,'stdout':out,'stderr':''})()
        return run
    def validate(self):
        with patch.object(mod,'validate_cost',lambda m:None): return mod.validate_manifest(self.manifest,self.git,self.fake_git())
    def test_actual_frozen_four_file_manifest_and_image_contract_validate(self):
        self.assertEqual(mod.OPERATOR_RUNTIME_MANIFEST_SHA256,mod.sha(Path(self.manifest['operatorRelease']['runtimeSourceManifestPath'])))
        self.assertEqual(mod.OPERATOR_RUNTIME_CONTENT_SHA256,mod.verify_operator_runtime_source(self.manifest['operatorRelease']))
        self.assertTrue(self.validate())
    def test_v3_exact_ten_file_inventory_and_two_external_revisions_validate(self):
        app,release=self._operator_v3_release()
        result=mod._validate_operator_release(release,self.task,app)
        self.assertEqual('1'*40,result['sourceCommit']); self.assertEqual('2'*40,result['phase15RuntimeSourceRevision'])
        self.assertNotEqual(result['sourceCommit'],result['phase15RuntimeSourceRevision'])
        self.assertEqual(mod.OPERATOR_RUNTIME_V3_MANIFEST_SHA256,result['runtimeSourceManifestSha256'])
        self.assertEqual(mod.OPERATOR_RUNTIME_V3_CONTENT_SHA256,result['runtimeSourceContentSha256'])
        bindings=mod._operator_v3_external_bindings(release)
        self.assertEqual({'phase14OperatorSourceRevision':'1'*40,'phase15RuntimeSourceRevision':'2'*40,'operatorImageIndexDigest':release['imageId'].removeprefix('sha256:'),'operatorImagePlatformDigest':release['platformDigest'].removeprefix('sha256:'),'operatorImageQualificationStatus':'QUALIFIED','operatorImageQualificationReceiptSha256':release['qualificationSha256']},bindings)
        labels=mod.expected_operator_labels_for_release(release)
        self.assertEqual('1'*40,labels['io.scholarchain.operator.source-commit']); self.assertEqual('2'*40,labels['io.scholarchain.operator.phase15-source-commit'])
        self.assertEqual(mod.OPERATOR_RUNTIME_V3_MANIFEST_SHA256,labels['io.scholarchain.operator.source-manifest-sha256'])

    def test_v3_rejects_legacy_four_file_inventory_and_stale_runner(self):
        app,release=self._operator_v3_release()
        legacy=self.runtime_root/'scripts'/'phase14'/'private_operator_source_manifest.json'
        release['runtimeSourceRoot']=str(self.runtime_root); release['runtimeSourceManifestPath']=str(legacy)
        with self.assertRaisesRegex(mod.Refuse,'operator_runtime_v3_manifest_raw_hash|operator_runtime_v3_manifest_path'): mod.verify_operator_runtime_inventory_v3(release,app)
        app,release=self._operator_v3_release(); stale=Path(release['runtimeSourceRoot'])/'experiments'/'phase15'/'live_runner.py'; stale.write_bytes(stale.read_bytes()+b'\n# stale D1 runner\n')
        with self.assertRaisesRegex(mod.Refuse,'operator_runtime_v3_file_bytes'): mod.verify_operator_runtime_inventory_v3(release,app)

    def test_v3_rejects_source_revision_request_and_image_receipt_mismatches(self):
        app,release=self._operator_v3_release(); qpath=Path(release['qualificationPath']); q=json.loads(qpath.read_text()); q['phase15RuntimeSourceRevision']='9'*40; qpath.write_text(json.dumps(q,sort_keys=True)); release['qualificationSha256']=mod.sha(qpath)
        with self.assertRaisesRegex(mod.Refuse,'operator_v3_qualification_binding'): mod._validate_operator_release(release,self.task,app)
        app,release=self._operator_v3_release(); qpath=Path(release['qualificationPath']); q=json.loads(qpath.read_text()); req=json.loads(Path(q['requestPath']).read_text()); req['source']['commit']='9'*40; Path(q['requestPath']).write_text(json.dumps(req)); q['requestSha256']=mod.sha(Path(q['requestPath'])); decision=Path(q['decisionPath']); d=json.loads(decision.read_text()); d['requestSha256']=q['requestSha256']; decision.write_text(json.dumps(d,sort_keys=True)); q['decisionSha256']=mod.sha(decision); qpath.write_text(json.dumps(q,sort_keys=True)); release['qualificationSha256']=mod.sha(qpath)
        with self.assertRaisesRegex(mod.Refuse,'operator_coordinator_qualification_decision_binding|operator_v3_request_source_binding'): mod._validate_operator_release(release,self.task,app)
        app,release=self._operator_v3_release(); manifest=Path(release['imageManifestPath']); image=json.loads(manifest.read_text()); image['phase15RuntimeSourceRevision']='9'*40; manifest.write_text(json.dumps(image,sort_keys=True)); release['imageManifestSha256']=mod.sha(manifest)
        with self.assertRaisesRegex(mod.Refuse,'operator_v3_image_manifest_binding'): mod._validate_operator_release(release,self.task,app)

    def test_v3_rejects_unqualified_or_mismatched_app_base(self):
        app,release=self._operator_v3_release(); wrong=dict(app); wrong['sourceCommit']='9'*40
        with self.assertRaisesRegex(mod.Refuse,'operator_runtime_v3_qualified_app_base_mismatch'): mod.verify_operator_runtime_inventory_v3(release,wrong)
        app,release=self._operator_v3_release(); release['phase15RuntimeSourceRevision']=None
        with self.assertRaisesRegex(mod.Refuse,'operator_v3_runtime_source_revision'): mod._validate_operator_release(release,self.task,app)
        app,release=self._operator_v3_release(); release['unapprovedExtra']='ignored?'
        with self.assertRaisesRegex(mod.Refuse,'operator_release_fields'): mod._validate_operator_release(release,self.task,app)
        app,release=self._operator_v3_release(); del release['phase15RuntimeSourceRevision']
        with self.assertRaisesRegex(mod.Refuse,'operator_runtime_manifest_binding'): mod._validate_operator_release(release,self.task,app)
        app,release=self._operator_v3_release(); qpath=Path(release['qualificationPath']); q=json.loads(qpath.read_text()); q['status']='SOURCE_INVENTORY_VERIFIED_NOT_RUNTIME_QUALIFIED'; qpath.write_text(json.dumps(q,sort_keys=True)); release['qualificationSha256']=mod.sha(qpath)
        with self.assertRaisesRegex(mod.Refuse,'operator_v3_qualification_binding'): mod._validate_operator_release(release,self.task,app)

    def test_v8_operator_manifest_and_content_cannot_be_silently_reused(self):
        op=self.manifest['operatorRelease']; op['runtimeSourceManifestSha256']='2fadd570cb2f877b19082abf31c36a43bf9a865fa51ae02d27aaec0d3f365349'; op['runtimeSourceContentSha256']='bb18bd803bf47573aed586329e0c87c1dd2d3dc6c49a401a97a8ac3f1ef78a7e'
        with self.assertRaisesRegex(mod.Refuse,'operator_runtime_manifest_binding'): self.validate()
    def test_operator_local_image_labels_follow_actual_dockerfile_not_generic_app_labels(self):
        op=self.manifest['operatorRelease']; path=Path(op['imageManifestPath']); payload=json.loads(path.read_text())
        self.assertEqual('private-phase15-operator',payload['labels']['io.scholarchain.runtime-kind'])
        self.assertNotIn('io.scholarchain.production.roles',payload['labels'])
        payload['labels']['io.scholarchain.runtime-kind']='qualified-operator-candidate'; path.write_text(json.dumps(payload,sort_keys=True)); op['imageManifestSha256']=mod.sha(path)
        with self.assertRaisesRegex(mod.Refuse,'operator_image_manifest_labels'): self.validate()
    def test_runtime_manifest_wholefile_and_canonical_content_hash_are_both_required(self):
        op=self.manifest['operatorRelease']; manifest=Path(op['runtimeSourceManifestPath']); manifest.write_text(manifest.read_text()+' ')
        with self.assertRaisesRegex(mod.Refuse,'operator_runtime_manifest_binding|operator_runtime_manifest_file_hash'): self.validate()
    def test_each_runtime_source_file_is_rehashed_against_the_frozen_manifest(self):
        source=Path(op:=self.manifest['operatorRelease']['runtimeSourceRoot'])/'scripts'/'phase14'/'private_operator_worker.py'; source.write_bytes(source.read_bytes()+b' ')
        with self.assertRaisesRegex(mod.Refuse,'operator_runtime_source_file_binding'): self.validate()
    def test_missing_runtime_manifest_and_wrong_canonical_content_hash_refuse(self):
        op=self.manifest['operatorRelease']; manifest=Path(op['runtimeSourceManifestPath']); saved=manifest.read_bytes(); manifest.unlink()
        with self.assertRaisesRegex(mod.Refuse,'operator_runtime_manifest_file_hash'): self.validate()
        manifest.write_bytes(saved); op['runtimeSourceContentSha256']='0'*64
        with self.assertRaisesRegex(mod.Refuse,'operator_runtime_manifest_binding'): self.validate()
    def test_operator_tree_tools_and_base_are_bound_across_manifest_qualification_and_docker_labels(self):
        for field, bad in [('sourceTree','e'*40),('awsCliSha256','a'*64),('gitSha256','b'*64)]:
            with self.subTest(field=field):
                self.manifest=self._manifest(); self.manifest['operatorRelease'][field]=bad
                with self.assertRaisesRegex(mod.Refuse,'operator_image_manifest_'+field): self.validate()
        self.manifest=self._manifest(); self.manifest['operatorRelease']['baseAppImage']='123456789012.dkr.ecr.us-east-2.amazonaws.com/app/runtime@sha256:'+'0'*64
        with self.assertRaisesRegex(mod.Refuse,'operator_base_app_image_binding'): self.validate()
    def test_operator_qualification_cannot_substitute_runtime_content_or_image_tree(self):
        op=self.manifest['operatorRelease']; qpath=Path(op['qualificationPath']); q=json.loads(qpath.read_text()); q['sourceContentSha256']='0'*64; qpath.write_text(json.dumps(q,sort_keys=True)); op['qualificationSha256']=mod.sha(qpath)
        with self.assertRaisesRegex(mod.Refuse,'operator_qualification_binding'): self.validate()
    def test_native_app_and_operator_images_keep_separate_provenance_schemas(self):
        self.assertTrue(self.validate()); self.manifest['appRelease']['imageId']=mod.LEGACY_IMAGE_ID
        with self.assertRaisesRegex(mod.Refuse,'app_source_manifest_image'): self.validate()
    def test_eight_reference_closure_keeps_operator_only_in_worker_repository(self):
        targets=mod.publication_targets(self.manifest)
        self.assertEqual(8,len(targets)); self.assertEqual(7,len({x[4] for x in targets})); self.assertEqual(8,len({(x[4],x[3]) for x in targets}))
        self.assertEqual('operator@worker',targets[-1][0]); self.assertEqual(self.manifest['repositories']['worker'],targets[-1][4])
    def test_optional_loader_schema_keeps_legacy8_and_adds_exactly_one_worker_reference(self):
        m=self._loader_manifest()
        with patch.object(mod,'validate_cost',lambda m:None): self.assertTrue(mod.validate_manifest(m,self.git,self.fake_git()))
        targets=mod.publication_targets(m)
        self.assertEqual(9,len(targets)); self.assertEqual(7,len({x[4] for x in targets})); self.assertEqual(9,len({(x[4],x[3]) for x in targets}))
        self.assertEqual('private-storage-loader@worker',targets[-1][0]); self.assertEqual('loader',targets[-1][1]); self.assertEqual(m['repositories']['worker'],targets[-1][4])
        self.assertEqual(8,len(mod.publication_targets(self.manifest)))
    def test_loader_requires_exact_coordinator_local_artifact_acceptance(self):
        m=self._loader_manifest(); acceptance=Path(m['loaderRelease']['coordinatorAcceptancePath']); data=json.loads(acceptance.read_text()); data['artifactKind']='operator'; acceptance.write_text(json.dumps(data,sort_keys=True)); m['loaderRelease']['coordinatorAcceptanceSha256']=mod.sha(acceptance)
        with patch.object(mod,'validate_cost',lambda m:None):
            with self.assertRaisesRegex(mod.Refuse,'loader_coordinator_artifact_acceptance_binding'): mod.validate_manifest(m,self.git,self.fake_git())
    def test_loader_rejects_wrong_kind_source_base_jar_and_image_bindings(self):
        for field,bad,reason in [('imageId','sha256:'+'0'*64,'loader_artifact_identity_binding'),('sourceCommit','0'*40,'loader_artifact_identity_binding'),('baseAppCommit','0'*40,'loader_artifact_identity_binding'),('driverJarSha256','0'*64,'loader_artifact_identity_binding'),('entrypointSha256','0'*64,'loader_artifact_identity_binding'),('classpathSha256','0'*64,'loader_artifact_identity_binding')]:
            with self.subTest(field=field):
                m=self._loader_manifest(); m['loaderRelease'][field]=bad
                with patch.object(mod,'validate_cost',lambda m:None):
                    with self.assertRaisesRegex(mod.Refuse,reason): mod.validate_manifest(m,self.git,self.fake_git())
    def test_loader_wrong_base_app_or_duplicate_tag_or_extra_reference_count_refuses(self):
        m=self._loader_manifest(); m['loaderRelease']['baseAppCommit']='0'*40
        with patch.object(mod,'validate_cost',lambda m:None):
            with self.assertRaisesRegex(mod.Refuse,'loader_artifact_identity_binding'): mod.validate_manifest(m,self.git,self.fake_git())
        m=self._loader_manifest(); m['loaderImmutableTag']=m['appImmutableTag']
        with patch.object(mod,'validate_cost',lambda m:None):
            with self.assertRaisesRegex(mod.Refuse,'loader_separate_immutable_tag_required'): mod.validate_manifest(m,self.git,self.fake_git())
        m=self._loader_manifest(); m['expectedCalls']['dockerPush']=10
        with patch.object(mod,'validate_cost',lambda m:None):
            with self.assertRaisesRegex(mod.Refuse,'expected_call_or_network_exposure_bounds'): mod.validate_manifest(m,self.git,self.fake_git())
    def test_fake_publish_checks_actual_operator_labels_and_eight_refs(self):
        m=self.manifest; app=m['appRelease']; op=m['operatorRelease']; docker=self.base/'docker.exe'; aws=self.base/'aws.exe'; helper=self.base/'docker-credential-approved.exe'
        for path in (docker,aws,helper): path.write_bytes(b'fake executable')
        now=datetime.now(timezone.utc); future=(now+timedelta(hours=1)).isoformat(); ledger=self.task/'ledger.json'; ledger.write_text(json.dumps({'cutoffUtc':future})); m['expiresAtUtc']=future; m['cost']={'ledgerPath':str(ledger)}
        m['docker']={'endpoint':'npipe:////./pipe/dockerDesktopLinuxEngine','credentialHelperName':'approved','credentialHelperPath':str(helper),'credentialHelperSha256':mod.sha(helper)}
        m['aws']={'path':str(aws),'sha256':mod.sha(aws),'profile':'scholarchain-readiness','expectedRoleArn':'arn:aws:iam::123456789012:role/publisher','expectedPrincipalArn':'arn:aws:sts::123456789012:assumed-role/publisher/session-001','contextHelperPath':str(self.context_helper),'contextHelperSha256':mod.WINDOWS_CONTEXT_SHA256,'resolverPointerPath':str(SDK_POINTER),'resolverPointerSha256':mod.SDK_RESOLVER_POINTER_SHA256}
        calls=[]; child_envs=[]; by_id={app['imageId']:app,op['imageId']:op}
        def runner(argv,**kwargs):
            calls.append(argv); child_envs.append(kwargs.get('env',{}))
            if argv[0]==str(docker):
                if argv[1:3]==['image','inspect'] and '--platform' not in argv: release=by_id[argv[3]]; out={'digest':release['imageId'],'mediaType':'application/vnd.oci.image.index.v1+json'}
                elif argv[1:3]==['image','inspect']:
                    release=by_id[argv[argv.index('--platform')+2]]; kind='app' if release is app else 'operator'; labels={'org.opencontainers.image.revision':release['sourceCommit'],'io.scholarchain.candidate-content-sha256':release['candidateContentSha256'],'io.scholarchain.production.roles':','.join(mod.ROLES),'io.scholarchain.source-kind':'COMMITTED','io.scholarchain.runtime-kind':'production-role-candidate'} if kind=='app' else {'io.scholarchain.runtime-kind':'private-phase15-operator','io.scholarchain.operator.source-commit':release['sourceCommit'],'io.scholarchain.operator.source-tree':release['sourceTree'],'io.scholarchain.operator.source-content-sha256':mod.OPERATOR_RUNTIME_CONTENT_SHA256,'io.scholarchain.operator.aws-cli-sha256':release['awsCliSha256'],'io.scholarchain.operator.git-sha256':release['gitSha256'],'io.scholarchain.operator.base-app-image':release['baseAppImage']}
                    out={'Descriptor':{'digest':release['platformDigest'],'mediaType':'application/vnd.oci.image.manifest.v1+json'},'Os':'linux','Architecture':'amd64','Size':1024,'Config':{'Labels':labels}}
                else: out={}
            elif argv[0]==str(aws) and argv[1:3]==['sts','get-caller-identity']: out={'Account':m['account'],'Arn':m['aws']['expectedPrincipalArn']}
            elif argv[0]==str(aws) and argv[2]=='describe-repositories':
                name=argv[argv.index('--repository-names')+1]; role=name.rsplit('/',1)[-1]; out={'repositories':[{'repositoryUri':m['repositories'][role],'imageTagMutability':'IMMUTABLE'}]}
            elif argv[0]==str(aws) and argv[2]=='batch-get-image':
                tag=argv[argv.index('--image-ids')+1].split('=',1)[1]; release=op if tag==m['operatorImmutableTag'] else app; idx={'schemaVersion':2,'mediaType':'application/vnd.oci.image.index.v1+json','manifests':[{'mediaType':'application/vnd.oci.image.manifest.v1+json','digest':release['platformDigest'],'size':4094,'platform':{'architecture':'amd64','os':'linux'}}]}; out={'images':[{'imageId':{'imageTag':tag,'imageDigest':release['imageId']},'imageManifest':json.dumps(idx,separators=(',',':'))}]}
            else: out={}
            return type('P',(),{'returncode':0,'stdout':json.dumps(out),'stderr':'suppressed'})()
        with patch.object(mod,'resolve_profile_credentials',return_value={'accessKeyId':'fake-key','secretAccessKey':'fake-secret','sessionToken':'fake-token'}) as resolver: result=mod.publish(m,docker,aws,runner,'synthetic-approval','e'*64)
        self.assertEqual({'profile':'scholarchain-readiness'}, {'profile':m['aws']['profile']}); resolver.assert_called_once_with(m['aws'],m['region'],m['maximumDurationSeconds'],m['operatorSource']['root'])
        self.assertEqual(len(calls),len(child_envs)); self.assertGreater(len(child_envs),0)
        self.assertEqual(str(aws),calls[0][0]); self.assertEqual(['sts','get-caller-identity'],calls[0][1:3]); self.assertEqual(8,len(result['references'])); self.assertEqual(7,len({x['repository'] for x in result['references']})); self.assertEqual(8,sum(argv[1]=='push' for argv in calls if argv[0]==str(docker))); self.assertEqual('operator@worker',result['references'][-1]['target']); self.assertTrue(all(x.get('AWS_ECR_DISABLE_CACHE')=='1' for x in child_envs)); self.assertFalse(any('SCHOLARCHAIN_ECR_KEY' in x for x in child_envs))

    def test_fake_publish_adds_only_ninth_loader_reference_without_relabeling_operator(self):
        m=self._loader_manifest(); app=m['appRelease']; op=m['operatorRelease']; loader=m['loaderRelease']; docker=self.base/'docker.exe'; aws=self.base/'aws.exe'; helper=self.base/'docker-credential-approved.exe'
        synthetic_index={'schemaVersion':2,'mediaType':'application/vnd.oci.image.index.v1+json','manifests':[{'mediaType':'application/vnd.oci.image.manifest.v1+json','digest':app['platformDigest'],'size':4094,'platform':{'architecture':'amd64','os':'linux'}}]}; app['imageId']='sha256:'+hashlib.sha256(json.dumps(synthetic_index,separators=(',',':')).encode()).hexdigest(); loader_index={'schemaVersion':2,'mediaType':'application/vnd.oci.image.index.v1+json','manifests':[{'mediaType':'application/vnd.oci.image.manifest.v1+json','digest':loader['platformDigest'],'size':4094,'platform':{'architecture':'amd64','os':'linux'}}]}; loader['imageId']='sha256:'+hashlib.sha256(json.dumps(loader_index,separators=(',',':')).encode()).hexdigest(); op['baseAppImage']=f"123456789012.dkr.ecr.us-east-2.amazonaws.com/app/runtime@{app['imageId']}"
        for path in (docker,aws,helper): path.write_bytes(b'fake executable')
        now=datetime.now(timezone.utc); future=(now+timedelta(hours=1)).isoformat(); ledger=self.task/'loader-ledger.json'; ledger.write_text(json.dumps({'cutoffUtc':future})); m['expiresAtUtc']=future; m['cost']={'ledgerPath':str(ledger)}
        m['docker']={'endpoint':'npipe:////./pipe/dockerDesktopLinuxEngine','credentialHelperName':'approved','credentialHelperPath':str(helper),'credentialHelperSha256':mod.sha(helper)}
        m['aws']={'path':str(aws),'sha256':mod.sha(aws),'profile':'scholarchain-readiness','expectedRoleArn':'arn:aws:iam::123456789012:role/publisher','expectedPrincipalArn':'arn:aws:sts::123456789012:assumed-role/publisher/session-001','contextHelperPath':str(self.context_helper),'contextHelperSha256':mod.WINDOWS_CONTEXT_SHA256,'resolverPointerPath':str(SDK_POINTER),'resolverPointerSha256':mod.SDK_RESOLVER_POINTER_SHA256}
        calls=[]; by_id={app['imageId']:app,op['imageId']:op,loader['imageId']:loader}; by_tag={app['immutableTag']:app,op['immutableTag']:op,m['loaderImmutableTag']:loader}
        def runner(argv,**kwargs):
            calls.append(argv)
            if argv[0]==str(docker):
                if argv[1:3]==['image','inspect']:
                    release=by_id[argv[3]] if '--platform' not in argv else by_id[argv[argv.index('--platform')+2]]
                    if '--platform' not in argv: out={'digest':release['imageId'],'mediaType':'application/vnd.oci.image.index.v1+json'}
                    else:
                        if release is app: labels={'org.opencontainers.image.revision':release['sourceCommit'],'io.scholarchain.candidate-content-sha256':release['candidateContentSha256'],'io.scholarchain.production.roles':','.join(mod.ROLES),'io.scholarchain.source-kind':'COMMITTED','io.scholarchain.runtime-kind':'production-role-candidate'}
                        elif release is op: labels=mod.expected_operator_labels_for_release(release)
                        else: labels=mod.expected_loader_labels_for_release(release)
                        out={'Descriptor':{'digest':release['platformDigest'],'mediaType':'application/vnd.oci.image.manifest.v1+json'},'Os':'linux','Architecture':'amd64','Size':1024,'Config':{'Labels':labels}}
                else: out={}
            elif argv[0]==str(aws) and argv[1:3]==['sts','get-caller-identity']: out={'Account':m['account'],'Arn':m['aws']['expectedPrincipalArn']}
            elif argv[0]==str(aws) and argv[2]=='describe-repositories':
                name=argv[argv.index('--repository-names')+1]; role=name.rsplit('/',1)[-1]; out={'repositories':[{'repositoryUri':m['repositories'][role],'imageTagMutability':'IMMUTABLE'}]}
            elif argv[0]==str(aws) and argv[2]=='batch-get-image':
                tag=argv[argv.index('--image-ids')+1].split('=',1)[1]; release=by_tag[tag]; idx={'schemaVersion':2,'mediaType':'application/vnd.oci.image.index.v1+json','manifests':[{'mediaType':'application/vnd.oci.image.manifest.v1+json','digest':release['platformDigest'],'size':4094,'platform':{'architecture':'amd64','os':'linux'}}]}; out={'images':[{'imageId':{'imageTag':tag,'imageDigest':release['imageId']},'imageManifest':json.dumps(idx,separators=(',',':'))}]}
            else: out={}
            return type('P',(),{'returncode':0,'stdout':json.dumps(out),'stderr':'suppressed'})()
        with patch.object(mod,'resolve_profile_credentials',return_value={'accessKeyId':'fake-key','secretAccessKey':'fake-secret','sessionToken':'fake-token'}): result=mod.publish(m,docker,aws,runner,'synthetic-approval','e'*64)
        self.assertEqual(9,len(result['references'])); self.assertEqual(7,len({x['repository'] for x in result['references']})); self.assertEqual(9,len({(x['repository'],x['immutableTag']) for x in result['references']})); self.assertEqual(6,sum(argv[1:3]==['image','inspect'] for argv in calls if argv[0]==str(docker))); self.assertEqual(9,sum(argv[1]=='push' for argv in calls if argv[0]==str(docker))); self.assertEqual(9,sum(argv[1]=='tag' for argv in calls if argv[0]==str(docker))); self.assertEqual(7,sum(argv[2]=='describe-repositories' for argv in calls if argv[0]==str(aws))); self.assertEqual(9,sum(argv[2]=='batch-get-image' for argv in calls if argv[0]==str(aws))); self.assertEqual('operator',result['references'][-2]['kind']); self.assertEqual('loader',result['references'][-1]['kind']); self.assertEqual('private-storage-loader',result['loaderArtifact']['kind']); self.assertEqual(mod.PRIVATE_LOADER_SOURCE_COMMIT,result['loaderArtifact']['sourceCommit'])

    def test_profile_resolver_freezes_only_memory_credentials_from_session(self):
        class Cred:
            access_key='fake-access'; secret_key='fake-secret'; token='fake-session'
        class Holder:
            _expiry_time=datetime.now(timezone.utc)+timedelta(hours=2)
            def get_frozen_credentials(self): return Cred()
        class Session:
            def get_credentials(self): return Holder()
        values=mod.resolve_profile_credentials({'profile':'scholarchain-readiness'},'us-east-2',600,session_factory=Session)
        self.assertEqual({'accessKeyId':'fake-access','secretAccessKey':'fake-secret','sessionToken':'fake-session'},values)
        class ExpiringSession:
            def get_credentials(self):
                class ExpiringHolder(Holder): _expiry_time=datetime.now(timezone.utc)+timedelta(seconds=30)
                return ExpiringHolder()
        with self.assertRaisesRegex(mod.Refuse,'credential_expiry_bound'): mod.resolve_profile_credentials({'profile':'scholarchain-readiness'},'us-east-2',600,session_factory=ExpiringSession)

    def test_profile_resolver_refreshes_expired_login_credentials_before_expiry_check(self):
        class RefreshingHolder:
            _expiry_time=datetime.now(timezone.utc)-timedelta(seconds=10)
            def get_frozen_credentials(self):
                self._expiry_time=datetime.now(timezone.utc)+timedelta(hours=2)
                return type('Frozen',(),{'access_key':'public-dummy-access','secret_key':'public-dummy-secret','token':'public-dummy-token'})()
        class RefreshingSession:
            holder=RefreshingHolder()
            def get_credentials(self): return self.holder
        session=RefreshingSession()
        values=mod.resolve_profile_credentials({'profile':'scholarchain-readiness'},'us-east-2',600,session_factory=lambda:session)
        self.assertEqual({'accessKeyId':'public-dummy-access','secretAccessKey':'public-dummy-secret','sessionToken':'public-dummy-token'},values)

        class ShortRefreshingHolder:
            _expiry_time=datetime.now(timezone.utc)-timedelta(seconds=10)
            def get_frozen_credentials(self):
                self._expiry_time=datetime.now(timezone.utc)+timedelta(seconds=30)
                return type('Frozen',(),{'access_key':'public-dummy-access','secret_key':'public-dummy-secret','token':'public-dummy-token'})()
        class ShortRefreshingSession:
            def get_credentials(self): return ShortRefreshingHolder()
        with self.assertRaisesRegex(mod.Refuse,'credential_expiry_bound'):
            mod.resolve_profile_credentials({'profile':'scholarchain-readiness'},'us-east-2',600,session_factory=ShortRefreshingSession)
    def test_coordinator_qualification_requires_exact_probe_review_request_and_authority(self):
        rel=self.manifest['appRelease']; probe=self.task/'production-probe.json'; probe.write_text(json.dumps({'image':rel['imageId']})); review=self.task/'restricted-review.json'; review.write_text(json.dumps({'verdict':'PASS'})); request=self.task/'request.json'; request.write_text(json.dumps({'scope':'synthetic'})); decision=self.task/'decision.json'
        q={'schema':'scholarchain.coordinator-image-qualification.v1','status':'COORDINATOR_ACCEPTED_QUALIFIED_UNDER_HUMAN_STANDING_AUTHORIZATION','imageKind':'app','profile':mod.NATIVE_PROFILE,'sourceManifestSha256':rel['sourceManifestSha256'],'sourceCommit':rel['sourceCommit'],'candidateContentSha256':rel['candidateContentSha256'],'imageIndexDigest':rel['imageId'],'platformLeafDigest':rel['platformDigest'],'productionProbePath':str(probe),'productionProbeSha256':mod.sha(probe),'restrictedReviewPath':str(review),'restrictedReviewSha256':mod.sha(review),'requestPath':str(request),'requestSha256':mod.sha(request),'decisionPath':str(decision),'decisionSha256':'d'*64,'authorityBasis':'HUMAN_STANDING_AUTHORIZATION_2026-11-25T17:50:54Z','acceptedUtc':self.now,'decisionRecordedUtc':self.now,'coordinatorDecisionTimeUtc':None}
        decision.write_text(json.dumps({'status':q['status'],'authorityBasis':q['authorityBasis'],'requestSha256':q['requestSha256'],'sourceManifestSha256':q['sourceManifestSha256'],'sourceCommit':q['sourceCommit'],'candidateContentSha256':q['candidateContentSha256'],'imageIndexDigest':q['imageIndexDigest'],'platformLeafDigest':q['platformLeafDigest'],'productionProbeSha256':q['productionProbeSha256'],'restrictedReviewSha256':q['restrictedReviewSha256'],'recordedUtc':q['decisionRecordedUtc'],'coordinatorDecisionTimeUtc':None,'personalHumanImageApproval':False,'personalHumanExactFutureHashApproval':False,'publicationAuthorized':False,'awsRuntimeOrDeploymentAuthorized':False,'finalPhaseHumanAcceptance':False})); q['decisionSha256']=mod.sha(decision)
        path=Path(rel['qualificationPath']); path.write_text(json.dumps(q,sort_keys=True)); rel['qualificationSha256']=mod.sha(path)
        self.assertEqual(q['status'],mod._qualification_matches(q,rel,'app',self.task)['mode'])
        q['restrictedReviewSha256']='not-a-digest'; path.write_text(json.dumps(q,sort_keys=True)); rel['qualificationSha256']=mod.sha(path)
        with self.assertRaisesRegex(mod.Refuse,'restrictedReview_binding'): mod._qualification_matches(q,rel,'app',self.task)

    @unittest.skipUnless(__import__('os').name == 'nt', 'requires the pinned native Windows AWS CLI')
    def test_publisher_native_child_environment_starts_pinned_cli_skeleton_without_auth(self):
        aws_binding=self.manifest['aws']
        context=mod.load_windows_context_helper(aws_binding,self.root)
        os_context=mod.approved_child_os_context(aws_binding,'us-east-2',self.root)
        self.assertTrue(os_context.get('USERPROFILE'))
        self.assertTrue(os_context.get('HOMEDRIVE'))
        self.assertTrue(os_context.get('HOMEPATH'))
        aws_path=Path(context.BINARIES['aws'][0])
        self.assertEqual('a7396ba231e73fa9f3126486154301d15a1128780bc8cf27a7823658279a5b8d',mod.sha(aws_path))
        env=dict(os_context)
        env.update({'PATH':context.windows_env('scholarchain-readiness','us-east-2',str(self.task))['PATH'],
            'AWS_CONFIG_FILE':'NUL','AWS_SHARED_CREDENTIALS_FILE':'NUL',
            'AWS_REGION':'us-east-2','AWS_DEFAULT_REGION':'us-east-2','AWS_EC2_METADATA_DISABLED':'true',
            'AWS_ACCESS_KEY_ID':'PUBLIC-DUMMY-ACCESS','AWS_SECRET_ACCESS_KEY':'PUBLIC-DUMMY-SECRET',
            'AWS_SESSION_TOKEN':'PUBLIC-DUMMY-TOKEN','AWS_RETRY_MODE':'standard','AWS_MAX_ATTEMPTS':'1',
            'AWS_PAGER':'','AWS_CLI_AUTO_PROMPT':'off','AWS_IGNORE_CONFIGURED_ENDPOINT_URLS':'true'})
        result=mod._capture([str(aws_path),'sts','get-caller-identity','--generate-cli-skeleton','input',
            '--endpoint-url','http://127.0.0.1:1','--output','json'],env=env,timeout_seconds=20,byte_limit=65536)
        self.assertEqual(0,result.returncode,result.stderr[:500])
        self.assertEqual({},json.loads(result.stdout))

    @unittest.skipUnless(__import__('os').name == 'nt', 'requires native Windows process creation flags')
    def test_capture_passes_create_suspended_bit_before_popen_can_start_child(self):
        observed={}
        class BeforeChildStart(Exception): pass
        def intercepted_popen(*args, **kwargs):
            observed['argv']=args[0]
            observed['creationflags']=kwargs.get('creationflags')
            raise BeforeChildStart('sentinel before process creation')
        with patch.object(mod,'_new_windows_job',return_value=(object(),object())), \
             patch.object(mod.subprocess,'Popen',side_effect=intercepted_popen):
            with self.assertRaises(BeforeChildStart):
                mod._capture(['public-dummy-sentinel'],env={},timeout_seconds=1,byte_limit=1024)
        self.assertEqual(['public-dummy-sentinel'],observed['argv'])
        self.assertEqual(getattr(mod.subprocess,'CREATE_NO_WINDOW',0) | 0x00000004,observed['creationflags'])
        self.assertEqual(0x00000004,observed['creationflags'] & 0x00000004)

    def _cache_support_fixture(self, helper, task, version="1.2.3"):
        build=task/'cache-build.go'; build.write_text('func BuildCredentialsCache(){ if disable { return NullCache{} } }')
        filecache=task/'cache-file.go'; filecache.write_text('func (c *FileCache) Get(){}; func (c *FileCache) Set(){}')
        stdout_path=task/'helper-version.stdout'; stdout_path.write_text('amazon-ecr-credential-helper\nVersion:    '+version+'\nGit commit: '+'a'*40+'\n',encoding='utf-8')
        version_path=task/'helper-version-evidence.json'
        helper_path=(self.base/'docker-credential-ecr-login.exe').resolve()
        version_path.write_text(json.dumps({'schema':'scholarchain.ecr-helper-version-evidence.v2','helperName':'ecr-login','helperVersion':version,'helperSha256':mod.sha(helper),'argv':[str(helper_path),'-v'],'exitCode':0,'stdoutPath':str(stdout_path),'stdoutSha256':mod.sha(stdout_path),'stdoutBytes':stdout_path.stat().st_size},sort_keys=True))
        facts=task/'official-cache-facts.md'; shutil.copyfile(mod.OFFICIAL_ECR_CACHE_FACTS_PATH,facts)
        proof={'schema':'scholarchain.ecr-helper-cache-disable-support-proof.v1','implementation':'amazon-ecr-credential-helper','helperName':'ecr-login','helperVersion':version,'helperSha256':mod.sha(helper),'disableEnvironment':'AWS_ECR_DISABLE_CACHE','disableValue':'1','cacheReadDisabled':True,'cacheWriteDisabled':True,'sourceRepository':'https://github.com/awslabs/amazon-ecr-credential-helper','sourceRevision':'a'*40,'sourceBuildFilePath':str(build),'sourceBuildFileSha256':mod.sha(build),'sourceFileCachePath':str(filecache),'sourceFileCacheSha256':mod.sha(filecache),'versionEvidencePath':str(version_path),'versionEvidenceSha256':mod.sha(version_path),'primaryFactsPath':str(facts),'primaryFactsSha256':mod.sha(facts),'independentReviewPath':str(task/'cache-proof-review.json'),'independentReviewSha256':''}
        proof_digest=hashlib.sha256(json.dumps({k:v for k,v in proof.items() if k not in ('independentReviewPath','independentReviewSha256')},sort_keys=True,separators=(',',':')).encode()).hexdigest()
        review={'schema':'scholarchain.ecr-helper-cache-disable-independent-review.v1','verdict':'PASS','helperSha256':mod.sha(helper),'helperVersion':version,'sourceRevision':proof['sourceRevision'],'sourceBuildFileSha256':proof['sourceBuildFileSha256'],'sourceFileCacheSha256':proof['sourceFileCacheSha256'],'primaryFactsSha256':proof['primaryFactsSha256'],'proofSha256':proof_digest}
        review_path=Path(proof['independentReviewPath']); review_path.write_text(json.dumps(review,sort_keys=True)); proof['independentReviewSha256']=mod.sha(review_path)
        proof_path=task/'cache-disable-support-proof.json'; proof_path.write_text(json.dumps(proof,sort_keys=True))
        return proof_path

    def test_helper_context_requires_structured_exact_cache_support_proof(self):
        docker=self.base/'docker.exe'; aws=self.base/'aws.exe'; git=self.base/'git.exe'; helper=self.base/'docker-credential-ecr-login.exe'
        for f in (docker,aws,helper): f.write_bytes(b'fake tool')
        m=self.manifest; m['docker']={'path':str(docker),'sha256':mod.sha(docker),'endpoint':'npipe:////./pipe/dockerDesktopLinuxEngine','credentialHelperContextReceiptPath':str(self.task/'helper-context.json'),'credentialHelperContextReceiptSha256':'0'*64,'credentialHelperName':'ecr-login','credentialHelperPath':str(helper),'credentialHelperSha256':mod.sha(helper)}
        m['aws'].update({'path':str(aws),'sha256':mod.sha(aws)}); m['git']={'path':str(git),'sha256':mod.sha(git)}
        proof_path=self._cache_support_fixture(helper,self.task)
        context={'schema':'scholarchain.approved-ecr-helper-context.v1','status':'APPROVED_CONTEXT_READY','account':m['account'],'region':m['region'],'registry':f"{m['account']}.dkr.ecr.{m['region']}.amazonaws.com",'helperName':'ecr-login','helperSha256':mod.sha(helper),'endpoint':m['docker']['endpoint'],'principalArn':m['aws']['expectedPrincipalArn'],'observedUtc':datetime.now(timezone.utc).isoformat(),'approvalId':'synthetic','cacheDisableProofPath':str(proof_path),'cacheDisableProofSha256':mod.sha(proof_path),'helperVersion':'1.2.3'}
        context_path=Path(m['docker']['credentialHelperContextReceiptPath'])
        def save_context():
            context_path.write_text(json.dumps(context,sort_keys=True)); m['docker']['credentialHelperContextReceiptSha256']=mod.sha(context_path)
        save_context()
        with patch.object(mod,'OFFICIAL_ECR_CACHE_FACTS_PATH',self.task/'official-cache-facts.md'):
            self.assertIsNone(mod.validate_tools(m,docker,aws,git))
            proof=json.loads(proof_path.read_text())
            missing=self.task/'missing-cache-proof.json'; context['cacheDisableProofPath']=str(missing); context['cacheDisableProofSha256']='0'*64; save_context()
            with self.assertRaisesRegex(mod.Refuse,'credential_helper_cache_disable_proof_hash'): mod.validate_tools(m,docker,aws,git)
            outside=self.base/'outside-cache-proof.json'; outside.write_text('{}'); context['cacheDisableProofPath']=str(outside); context['cacheDisableProofSha256']=mod.sha(outside); save_context()
            with self.assertRaisesRegex(mod.Refuse,'credential_helper_cache_disable_proof_hash'): mod.validate_tools(m,docker,aws,git)
            context['cacheDisableProofPath']=str(proof_path); context['cacheDisableProofSha256']=mod.sha(proof_path); save_context()
            mutations=[
                ('helperVersion','9.9.9','credential_helper_cache_disable_proof_schema_or_binding'),
                ('helperSha256','0'*64,'credential_helper_cache_disable_proof_schema_or_binding'),
                ('disableEnvironment','AWS_ECR_IGNORE_CREDS_STORAGE','credential_helper_cache_disable_proof_schema_or_binding'),
                ('cacheReadDisabled',False,'credential_helper_cache_disable_proof_schema_or_binding'),
                ('cacheWriteDisabled',False,'credential_helper_cache_disable_proof_schema_or_binding'),
                ('sourceBuildFileSha256','0'*64,'credential_helper_cache_proof_artifact_binding_sourceBuildFilePath'),
                ('independentReviewSha256','0'*64,'credential_helper_cache_proof_artifact_binding_independentReviewPath'),
                ('sourceRevision','not-a-revision','credential_helper_cache_disable_proof_schema_or_binding'),
                ('primaryFactsSha256','0'*64,'credential_helper_cache_proof_artifact_binding_primaryFactsPath'),
            ]
            for key,value,reason in mutations:
                candidate=dict(proof); candidate[key]=value; proof_path.write_text(json.dumps(candidate,sort_keys=True)); context['cacheDisableProofSha256']=mod.sha(proof_path); save_context()
                with self.subTest(key=key):
                    with self.assertRaisesRegex(mod.Refuse,reason): mod.validate_tools(m,docker,aws,git)
            proof_path.write_text(json.dumps(proof,sort_keys=True)); context['cacheDisableProofSha256']=mod.sha(proof_path); context['helperVersion']='9.9.9'; save_context()
            with self.assertRaisesRegex(mod.Refuse,'credential_helper_cache_disable_proof_schema_or_binding'): mod.validate_tools(m,docker,aws,git)
            context['helperVersion']='not-a-version'; save_context()
            with self.assertRaisesRegex(mod.Refuse,'credential_helper_context_receipt_binding'): mod.validate_tools(m,docker,aws,git)
            context['helperVersion']='1.2.3'; save_context()
            version_evidence_path=Path(proof['versionEvidencePath']); version_evidence=json.loads(version_evidence_path.read_text())
            stdout_path=Path(version_evidence['stdoutPath']); good_stdout=stdout_path.read_bytes()
            stdout_path.write_text('amazon-ecr-credential-helper\nVersion:    9.9.9\nGit commit: '+proof['sourceRevision']+'\n',encoding='utf-8'); version_evidence['stdoutSha256']=mod.sha(stdout_path); version_evidence['stdoutBytes']=stdout_path.stat().st_size; version_evidence_path.write_text(json.dumps(version_evidence,sort_keys=True)); proof['versionEvidenceSha256']=mod.sha(version_evidence_path); proof_path.write_text(json.dumps(proof,sort_keys=True)); context['cacheDisableProofSha256']=mod.sha(proof_path); save_context()
            with self.assertRaisesRegex(mod.Refuse,'credential_helper_version_stdout_mismatch'): mod.validate_tools(m,docker,aws,git)
            stdout_path.write_bytes(good_stdout); version_evidence['stdoutSha256']=mod.sha(stdout_path); version_evidence['stdoutBytes']=stdout_path.stat().st_size; version_evidence_path.write_text(json.dumps(version_evidence,sort_keys=True)); proof['versionEvidenceSha256']=mod.sha(version_evidence_path); proof_path.write_text(json.dumps(proof,sort_keys=True)); context['cacheDisableProofSha256']=mod.sha(proof_path); save_context()
            forged=bytearray(good_stdout); version_line=good_stdout.index(b'Version:'); forged[version_line+8]=ord('4'); stdout_path.write_bytes(forged); version_evidence['stdoutSha256']=mod.sha(stdout_path); version_evidence['stdoutBytes']=stdout_path.stat().st_size; version_evidence_path.write_text(json.dumps(version_evidence,sort_keys=True)); proof['versionEvidenceSha256']=mod.sha(version_evidence_path); proof_path.write_text(json.dumps(proof,sort_keys=True)); context['cacheDisableProofSha256']=mod.sha(proof_path); save_context()
            with self.assertRaisesRegex(mod.Refuse,'credential_helper_version_stdout_mismatch'): mod.validate_tools(m,docker,aws,git)
            context['helperVersion']='1.2.3'; save_context()
            version_evidence['argv']=[str((self.base/'docker-credential-ecr-login.exe').resolve()),'version']; version_evidence_path.write_text(json.dumps(version_evidence,sort_keys=True)); proof['versionEvidenceSha256']=mod.sha(version_evidence_path); proof_path.write_text(json.dumps(proof,sort_keys=True)); context['cacheDisableProofSha256']=mod.sha(proof_path); save_context()
            with self.assertRaisesRegex(mod.Refuse,'credential_helper_version_command_binding'): mod.validate_tools(m,docker,aws,git)
            version_evidence['argv']=[str((self.base/'docker-credential-ecr-login.exe').resolve()),'-v']; version_evidence_path.write_text(json.dumps(version_evidence,sort_keys=True)); proof['versionEvidenceSha256']=mod.sha(version_evidence_path); proof_path.write_text(json.dumps(proof,sort_keys=True)); context['cacheDisableProofSha256']=mod.sha(proof_path); save_context()
            stdout_path.write_text('wrong-helper\nVersion:    1.2.3\nGit commit: '+proof['sourceRevision']+'\n',encoding='utf-8'); version_evidence['stdoutSha256']=mod.sha(stdout_path); version_evidence['stdoutBytes']=stdout_path.stat().st_size; version_evidence_path.write_text(json.dumps(version_evidence,sort_keys=True)); proof['versionEvidenceSha256']=mod.sha(version_evidence_path); proof_path.write_text(json.dumps(proof,sort_keys=True)); context['cacheDisableProofSha256']=mod.sha(proof_path); save_context()
            with self.assertRaisesRegex(mod.Refuse,'credential_helper_version_banner_shape'): mod.validate_tools(m,docker,aws,git)
            stdout_path.write_text('amazon-ecr-credential-helper\nVersion:    1.2.3\nGit commit: '+'b'*40+'\n',encoding='utf-8'); version_evidence['stdoutSha256']=mod.sha(stdout_path); version_evidence['stdoutBytes']=stdout_path.stat().st_size; version_evidence_path.write_text(json.dumps(version_evidence,sort_keys=True)); proof['versionEvidenceSha256']=mod.sha(version_evidence_path); proof_path.write_text(json.dumps(proof,sort_keys=True)); context['cacheDisableProofSha256']=mod.sha(proof_path); save_context()
            with self.assertRaisesRegex(mod.Refuse,'credential_helper_version_commit_mismatch'): mod.validate_tools(m,docker,aws,git)
            stdout_path.write_bytes(good_stdout); version_evidence['stdoutSha256']=mod.sha(stdout_path); version_evidence['stdoutBytes']=stdout_path.stat().st_size; version_evidence_path.write_text(json.dumps(version_evidence,sort_keys=True)); proof['versionEvidenceSha256']=mod.sha(version_evidence_path); proof_path.write_text(json.dumps(proof,sort_keys=True)); context['cacheDisableProofSha256']=mod.sha(proof_path); save_context()
            proof['helperSha256']='f'*64; proof_path.write_text(json.dumps(proof,sort_keys=True)); context['cacheDisableProofSha256']=mod.sha(proof_path); save_context()
            with self.assertRaisesRegex(mod.Refuse,'credential_helper_cache_disable_proof_schema_or_binding'): mod.validate_tools(m,docker,aws,git)
    def test_publisher_approval_hash_pins_nested_cache_evidence(self):
        now=datetime.now(timezone.utc); m={'notBeforeUtc':(now-timedelta(minutes=1)).isoformat(),'expiresAtUtc':(now+timedelta(minutes=5)).isoformat(),'docker':{'credentialHelperContextReceiptSha256':'1'*64},'helperContext':{'cacheDisableProofSha256':'2'*64}}
        manifest_digest=hashlib.sha256(json.dumps(m,sort_keys=True,separators=(',',':')).encode()).hexdigest()
        approval={'schema':mod.APPROVAL_SCHEMA,'manifestSha256':manifest_digest,'manifest':m,'requestSha256':'3'*64,'approver':'reviewer','approvalId':'approval-01','decision':'APPROVE'}
        canonical=lambda value: hashlib.sha256(json.dumps(value,sort_keys=True,separators=(',',':')).encode()).hexdigest()
        trusted_hash=canonical(approval); paths=(self.base/'docker.exe',self.base/'aws.exe',self.base/'git.exe')
        with patch.object(mod,'validate_tools'),patch.object(mod,'validate_manifest'):
            self.assertIsNone(mod.validate(m,approval,trusted_hash,trusted_hash,*paths))
            tampered=dict(m); tampered['helperContext']=dict(m['helperContext'],cacheDisableProofSha256='4'*64)
            with self.assertRaisesRegex(mod.Refuse,'approval_manifest_binding'): mod.validate(tampered,approval,trusted_hash,trusted_hash,*paths)
            changed=dict(approval); changed['manifest']=tampered; changed['manifestSha256']=hashlib.sha256(json.dumps(tampered,sort_keys=True,separators=(',',':')).encode()).hexdigest(); changed_hash=canonical(changed)
            with self.assertRaisesRegex(mod.Refuse,'approval_digest'): mod.validate(tampered,changed,changed_hash,trusted_hash,*paths)

    def test_wrong_profile_principal_is_refused_before_any_docker_call(self):
        m=self.manifest; docker=self.base/'docker.exe'; aws=self.base/'aws.exe'; helper=self.base/'docker-credential-approved.exe'
        for f in (docker,aws,helper): f.write_bytes(b'fake executable')
        future=(datetime.now(timezone.utc)+timedelta(hours=1)).isoformat(); ledger=self.task/'ledger.json'; ledger.write_text(json.dumps({'cutoffUtc':future}))
        m['expiresAtUtc']=future; m['cost']={'ledgerPath':str(ledger)}; m['maximumDurationSeconds']=300
        m['docker']={'credentialHelperName':'approved','credentialHelperPath':str(helper),'credentialHelperSha256':mod.sha(helper),'endpoint':'npipe:////./pipe/dockerDesktopLinuxEngine'}
        m['aws']={'path':str(aws),'sha256':mod.sha(aws),'profile':'scholarchain-readiness','expectedRoleArn':'arn:aws:iam::123456789012:role/publisher','expectedPrincipalArn':'arn:aws:sts::123456789012:assumed-role/publisher/session-001','contextHelperPath':str(self.context_helper),'contextHelperSha256':mod.WINDOWS_CONTEXT_SHA256,'resolverPointerPath':str(SDK_POINTER),'resolverPointerSha256':mod.SDK_RESOLVER_POINTER_SHA256}
        calls=[]
        def runner(argv,**kwargs):
            calls.append(argv)
            return type('P',(),{'returncode':0,'stdout':json.dumps({'Account':'999999999999','Arn':'arn:aws:sts::999999999999:assumed-role/wrong/session'}),'stderr':''})()
        with patch.object(mod,'resolve_profile_credentials',return_value={'accessKeyId':'fake-access','secretAccessKey':'fake-secret','sessionToken':'fake-token'}):
            with self.assertRaisesRegex(mod.Refuse,'aws_identity_mismatch'): mod.publish(m,docker,aws,runner,'synthetic','f'*64)
        self.assertEqual(1,len(calls)); self.assertEqual(str(aws),calls[0][0]); self.assertEqual('get-caller-identity',calls[0][2])

    def test_iam_role_path_binds_to_sts_role_basename_and_rejects_wrong_account_or_role(self):
        account='001531385091'
        role='arn:aws:iam::001531385091:role/managed/AccountFullAccessRole'
        principal='arn:aws:sts::001531385091:assumed-role/AccountFullAccessRole/34d8a488-3031-70f6-6f03-370306ed6cde'
        self.assertTrue(mod.validate_role_principal_binding(account,role,principal))
        with self.assertRaisesRegex(mod.Refuse,'aws_role_or_session_principal_binding'):
            mod.validate_role_principal_binding('999999999999',role,principal)
        with self.assertRaisesRegex(mod.Refuse,'aws_role_or_session_principal_binding'):
            mod.validate_role_principal_binding(account,role,principal.replace('AccountFullAccessRole','OtherRole'))

    def test_accepted_windows_context_helper_exact_hash_and_safe_environment(self):
        helper=mod.load_windows_context_helper(self.manifest['aws'],self.root)
        env=helper.windows_env('scholarchain-readiness','us-east-2',str(self.task/'runtime-data'))
        self.assertEqual('scholarchain-readiness',env['AWS_PROFILE']); self.assertEqual('us-east-2',env['AWS_REGION']); self.assertEqual('1',env['AWS_MAX_ATTEMPTS'])
        self.assertNotIn('AWS_ACCESS_KEY_ID',env); self.assertNotIn('AWS_SECRET_ACCESS_KEY',env); self.assertNotIn('AWS_SESSION_TOKEN',env)
        self.context_helper.write_bytes(self.context_helper.read_bytes()+b'\n')
        with self.assertRaisesRegex(mod.Refuse,'windows_context_helper_binding'): mod.load_windows_context_helper(self.manifest['aws'],self.root)

    def test_native_descriptor_artifact_is_exact_and_not_just_a_weights_digest(self):
        rel=self.manifest['appRelease']; descriptor=rel['modelDescriptor']; path=Path(descriptor['path'])
        self.assertEqual(mod.NATIVE_DESCRIPTOR_SHA256,mod.sha(path)); self.assertEqual(mod.NATIVE_DESCRIPTOR,json.loads(path.read_text()))
        descriptor['descriptor']['transport']='wrong-transport'
        with self.assertRaisesRegex(mod.Refuse,'native_embedding_descriptor_mismatch'): mod._validate_qualified_release(rel,'app',self.task)

class EcrHelperBannerRegressionTests(unittest.TestCase):
    def test_captured_upstream_banner_and_strict_wrong_version_commit_or_extra_line_rejection(self):
        evidence = HERE / 'fixtures' / 'ecr-helper-version.stdout'
        raw = evidence.read_bytes()
        self.assertEqual(mod.sha(evidence), 'f7252953429d8c4bed93cc4cb87ce65eab7763194e14f3f558fc0116e2933fbd')
        self.assertEqual(mod.parse_ecr_helper_version_banner(
            raw, expected_version='0.8.0', expected_commit='388a708931c25b953eb88e6a40f4ef67cd0278fe'),
            ('0.8.0', '388a708931c25b953eb88e6a40f4ef67cd0278fe'))
        for bad, reason in (
            (raw.replace(b'0.8.0', b'0.9.0'), 'credential_helper_version_stdout_mismatch'),
            (raw.replace(b'388a708931c25b953eb88e6a40f4ef67cd0278fe', b'4' * 40), 'credential_helper_version_commit_mismatch'),
            (raw + b'extra\n', 'credential_helper_version_banner_shape'),
        ):
            with self.subTest(reason=reason), self.assertRaisesRegex(mod.Refuse, reason):
                mod.parse_ecr_helper_version_banner(
                    bad, expected_version='0.8.0', expected_commit='388a708931c25b953eb88e6a40f4ef67cd0278fe')


class EstimatedCostContextTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory(prefix='sc-cost-v2-')
        self.root = Path(self.tmp.name)
        self.evidence = self.root / 'cost-source.txt'
        self.evidence.write_text('synthetic public evidence fixture\n', encoding='utf-8')
        now = datetime.now(timezone.utc)
        observed = now - timedelta(hours=2)
        recorded = now - timedelta(seconds=20)
        prepared = now - timedelta(seconds=10)
        expiry = now + timedelta(minutes=5)
        scope_expiry = now + timedelta(minutes=6)
        self.ledger = {
            'schema':'scholarchain.ecr-cost-ledger.v2-coordinator-estimated',
            'status':'COORDINATOR_ESTIMATED_READONLY','account':'123456789012','currency':'USD',
            'cumulativeCeilingCents':2500,'estimatedGrossCents':1000,'residualCarryCents':50,
            'billingObservedUtc':observed.isoformat(),'billingDataCutoffUtc':None,
            'sourceEvidencePath':str(self.evidence),'sourceEvidenceSha256':mod.sha(self.evidence),
            'accountingPreparedUtc':prepared.isoformat(),'costScopeExpiresUtc':scope_expiry.isoformat(),
        }
        self.ledger_path = self.root / 'ledger.json'
        self.ledger_path.write_text(json.dumps(self.ledger, sort_keys=True), encoding='utf-8')
        self.authority = {
            'schema':'scholarchain.coordinator-cost-basis.v1','status':'COORDINATOR_ESTIMATED_COST_BASIS',
            'account':'123456789012','currency':'USD','cumulativeCeilingCents':2500,
            'estimatedGrossCents':1000,'residualCarryCents':50,'billingObservedUtc':self.ledger['billingObservedUtc'],
            'billingDataCutoffUtc':None,'sourceEvidenceSha256':mod.sha(self.evidence),
            'authorityBasis':'HUMAN_STANDING_AUTHORIZATION_2026-11-25T17:50:54Z',
            'personalHumanExactCostApproval':False,'recordedUtc':recorded.isoformat(),
        }
        self.authority_path = self.root / 'authority.json'
        self.authority_path.write_text(json.dumps(self.authority, sort_keys=True), encoding='utf-8')
        self.context = {
            'schema':'scholarchain.ecr-cost-context.v2-coordinator-estimated',
            'status':'COORDINATOR_ESTIMATED_LEDGER_CONTEXT','account':'123456789012','currency':'USD',
            'ledgerSha256':mod.sha(self.ledger_path),**{k:self.ledger[k] for k in (
                'cumulativeCeilingCents','estimatedGrossCents','residualCarryCents','billingObservedUtc',
                'billingDataCutoffUtc','sourceEvidencePath','sourceEvidenceSha256','accountingPreparedUtc','costScopeExpiresUtc')},
            'authorityRecordPath':str(self.authority_path),'authorityRecordSha256':mod.sha(self.authority_path),
        }
        self.context_path = self.root / 'context.json'
        self.context_path.write_text(json.dumps(self.context, sort_keys=True), encoding='utf-8')
        self.manifest = {'taskEvidenceRoot':str(self.root),'account':'123456789012',
            'maximumRunCents':100,'expiresAtUtc':expiry.isoformat(),
            'cost':{'ledgerPath':str(self.ledger_path),'ledgerSha256':mod.sha(self.ledger_path),
                'contextPath':str(self.context_path),'contextSha256':mod.sha(self.context_path),
                'cumulativeCeilingCents':2500,'residualCarryCents':50,'runKnownCents':50,
                'runResidualCents':25,'estimatedGrossCents':1000}}

    def tearDown(self): self.tmp.cleanup()

    def reseal(self):
        for field in ('cumulativeCeilingCents','estimatedGrossCents','residualCarryCents','billingObservedUtc','billingDataCutoffUtc','sourceEvidencePath','sourceEvidenceSha256','accountingPreparedUtc','costScopeExpiresUtc'):
            self.context[field]=self.ledger[field]
            if field in self.authority: self.authority[field]=self.ledger[field]
        self.manifest['cost']['cumulativeCeilingCents']=self.ledger['cumulativeCeilingCents']
        self.manifest['cost']['estimatedGrossCents']=self.ledger['estimatedGrossCents']
        self.manifest['cost']['residualCarryCents']=self.ledger['residualCarryCents']
        self.ledger_path.write_text(json.dumps(self.ledger, sort_keys=True), encoding='utf-8')
        self.authority_path.write_text(json.dumps(self.authority, sort_keys=True), encoding='utf-8')
        self.context['ledgerSha256']=mod.sha(self.ledger_path)
        self.context['authorityRecordSha256']=mod.sha(self.authority_path)
        self.context_path.write_text(json.dumps(self.context, sort_keys=True), encoding='utf-8')
        self.manifest['cost']['ledgerSha256']=mod.sha(self.ledger_path)
        self.manifest['cost']['contextSha256']=mod.sha(self.context_path)

    def test_valid_estimated_context_preserves_unknown_billing_cutoff_and_scope_expiry(self):
        self.reseal()
        self.assertIsNone(mod.validate_cost(self.manifest))
        self.ledger['billingObservedUtc']=None
        self.authority['billingObservedUtc']=None
        self.context['billingObservedUtc']=None
        self.reseal()
        self.assertIsNone(mod.validate_cost(self.manifest))

    def test_estimated_context_rejects_overbudget_bad_authority_stale_scope_and_type_confusion(self):
        cases = (
            ('estimatedGrossCents', 2500, 'cumulative_gross_cost_ceiling'),
            ('billingDataCutoffUtc', '2026-11-25T00:00:00Z', 'estimated_billing_cutoff_or_source_binding'),
            ('cumulativeCeilingCents', True, 'cumulative_gross_cost_ceiling'),
        )
        for field, value, reason in cases:
            with self.subTest(field=field):
                original=self.ledger[field]; self.ledger[field]=value; self.reseal()
                with self.assertRaisesRegex(mod.Refuse, reason): mod.validate_cost(self.manifest)
                self.ledger[field]=original; self.reseal()
        self.authority['personalHumanExactCostApproval']=True; self.reseal()
        with self.assertRaisesRegex(mod.Refuse, 'estimated_authority_record_schema_or_status'): mod.validate_cost(self.manifest)
        self.authority['personalHumanExactCostApproval']=False
        self.ledger['accountingPreparedUtc']=(datetime.now(timezone.utc)-timedelta(minutes=10)).isoformat(); self.reseal()
        with self.assertRaisesRegex(mod.Refuse, 'estimated_cost_freshness_or_expiry'): mod.validate_cost(self.manifest)
        self.ledger['accountingPreparedUtc']=(datetime.now(timezone.utc)-timedelta(seconds=10)).isoformat(); self.reseal()
        self.ledger['billingObservedUtc']=(datetime.now(timezone.utc)+timedelta(minutes=1)).isoformat()
        self.context['billingObservedUtc']=self.ledger['billingObservedUtc']
        self.authority['billingObservedUtc']=self.ledger['billingObservedUtc']
        self.reseal()
        with self.assertRaisesRegex(mod.Refuse, 'estimated_cost_freshness_or_expiry'): mod.validate_cost(self.manifest)


if __name__=='__main__': unittest.main()


