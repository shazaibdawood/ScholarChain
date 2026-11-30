package edu.uic.scholarchain.hadoop;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.io.Text;
import org.apache.hadoop.mapreduce.TaskInputOutputContext;
public final class StageContext {
  private final TaskInputOutputContext<?,?,?,?> c;
  public StageContext(TaskInputOutputContext<?,?,?,?> c){this.c=c;}
  public Configuration getConfiguration(){return c.getConfiguration();}
  public org.apache.hadoop.mapreduce.Counter getCounter(String g,String n){return c.getCounter(g,n);}
  @SuppressWarnings({"rawtypes","unchecked"})
  public void write(Text k,Text v){try{((TaskInputOutputContext)c).write(k,v);}catch(java.io.IOException|InterruptedException e){throw new RuntimeException(e);}}
}
