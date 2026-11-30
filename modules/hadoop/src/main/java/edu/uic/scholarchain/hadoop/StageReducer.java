package edu.uic.scholarchain.hadoop;
import java.lang.Iterable;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.Reducer;
public abstract class StageReducer extends Reducer<Object,Object,Text,Text>{
  protected final void reduce(Object k,Iterable<Object> v,Context c){process(k,v,new StageContext(c));}
  public abstract void process(Object k,Iterable<Object> v,StageContext c);
}
