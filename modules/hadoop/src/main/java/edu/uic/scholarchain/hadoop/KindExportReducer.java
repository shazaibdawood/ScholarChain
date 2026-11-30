package edu.uic.scholarchain.hadoop;
import java.io.IOException;
import java.util.*;
import org.apache.hadoop.io.*;
import org.apache.hadoop.mapreduce.*;
import org.apache.hadoop.mapreduce.lib.output.MultipleOutputs;
public final class KindExportReducer extends Reducer<Object,Object,NullWritable,Text>{
 private MultipleOutputs<NullWritable,Text> out;
 protected void setup(Context c){out=new MultipleOutputs<>(c);}
 protected void reduce(Object k,Iterable<Object> vs,Context c)throws IOException,InterruptedException{
  String kind=k.toString().split("\\|",2)[0];
  Set<String> ok=new HashSet<>(Arrays.asList("work","author-mention","metadata","profile","topic","institution","team","author-paper","pair-candidate","match-candidate","exact-index","block-report","reject"));
  if(ok.contains(kind)) for(Object v:vs) out.write(NullWritable.get(),new Text(v.toString()),"schema_version=1/kind="+kind+"/part");
 }
 protected void cleanup(Context c)throws IOException,InterruptedException{out.close();}
}
