package com.yunyoucloud.plc4x.service.opcua;

import com.yunyoucloud.plc4x.core.annotations.PlcVariable;
import com.yunyoucloud.plc4x.core.enums.EDataType;
import com.yunyoucloud.plc4x.core.enums.PlcDisplayType;
import lombok.Data;
import lombok.NoArgsConstructor;
import lombok.ToString;
import lombok.experimental.Accessors;

@Data
@ToString
@NoArgsConstructor
@Accessors(chain = true)
public class LaserSendDB {

	/**
	 * 心跳
	 */
	private Boolean bHeart = false;

	/**
	 * 是否整个对象写入
	 */
	private Boolean isAllWrite = true;

	/**
	 * 中控状态 0-良好,1-异常
	 */
	@PlcVariable(
		type = EDataType.BOOL,
		address = "ns=1;s=Robot_Alarm",
		display = "中控状态",
		displayType = PlcDisplayType.OPTION,
		displayConfig = "true-异常,false-良好",
		sort = 1
	)
	private Boolean deviceStatus1;

	public static final String ROBOT_COMMAND_FIELD_NAME = "deviceStatus1";

	/**
	 * 切割程序位置
	 */
	@PlcVariable(
		type = EDataType.STRING,
		address = "ns=1;s=selectProgram",
		display = "切割程序",
		displayType = PlcDisplayType.STR,
		sort = 3
	)
	private String programPosition;

	/**
	 * 工艺参数位置
	 */
	@PlcVariable(
		type = EDataType.STRING,
		address = "ns=1;s=selectTechParam",
		display = "工艺参数",
		displayType = PlcDisplayType.STR,
		sort = 4
	)
	private String techParamPosition;

	/**
	 * 指令，0-无命令,1-启动命令,2-换台命令
	 */
//	@PlcVariable(
//		type = EDataType.FLOAT64,
//		address = "ns=1;s=P592",
//		display = "指令",
//		displayType = PlcDisplayType.OPTION,
//		displayConfig = "0.0-无命令,1.0-启动命令,2.0-换台命令",
//		sort = 2
//	)
	private Double startProcess;

	public static final String START_PROCESS_COMMAND_FIELD_NAME = "startProcess";

	/**
	 * 装料反馈，0-未完成,1-已完成
	 */
	@PlcVariable(
		type = EDataType.BOOL,
		address = "ns=1;s=Load_Finish",
		display = "装料反馈",
		displayType = PlcDisplayType.OPTION,
		displayConfig = "false-未完成,true-已完成",
		sort = 5
	)
	private Boolean uploadStatus;

	public static final String UPLOAD_STATUS_COMMAND_FIELD_NAME = "uploadStatus";

	/**
	 * 卸料反馈，0-未完成,1-已完成
	 */
	@PlcVariable(
		type = EDataType.BOOL,
		address = "ns=1;s=Unload_Finish",
		display = "卸料反馈",
		displayType = PlcDisplayType.OPTION,
		displayConfig = "false-未完成,true-已完成",
		sort = 6
	)
	private Boolean downLoadStatus;

	public static final String DOWNLOAD_STATUS_COMMAND_FIELD_NAME = "downLoadStatus";

	/**
	 * 模拟程序有用，实际无用
	 */
	private String taskCode;

	public Short handleSendHeart(Short oldValue) {
		if (oldValue < 255) {
			return (short) (oldValue + 1);
		} else {
			return 0;
		}
	}
}
