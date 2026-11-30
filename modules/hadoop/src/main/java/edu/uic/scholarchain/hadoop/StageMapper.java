package edu.uic.scholarchain.hadoop;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Mapper;
public abstract class StageMapper extends Mapper<Object,Object,Text,Text>{
  protected final void map(Object k,Object v,Context c){process(k,v,new StageContext(c));}
  public abstract void process(Object k,Object v,StageContext c);
}
